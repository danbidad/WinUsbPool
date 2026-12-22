use super::config::{drive_point, mount_root};
use super::errors::{describe_member, format_pool_error, pool_member_labels};
use super::mount::{mount_locked, mount_with_log};
use super::volume_ops::{
    admin_with_partial_results_and_progress, allocate_member_folder, default_cluster_bytes,
    execute_members, folder_name, managed_mount_path_key, prepare_format, record_managed_mount,
    reviewed_volume, storage_paths, MemberInput, NewMember,
};
use super::volumes::{reset_assignment_source, usb, volume};
use super::{background, background_logged, changed, log_result, member_error, require_unexpired};
use crate::{
    config::default_ram_cache_mb, config::GuiConfig, config::MountMode, config::RegisteredPool,
    config::MIB, fallible, i18n::is_ko, i18n::t, log::log, log::Level, state::AppState, state::Job,
    state::RecoverLock, Result,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::BTreeSet, fs, io, os::windows::ffi::OsStrExt, os::windows::fs::MetadataExt,
    path::Component, path::Path, path::PathBuf, sync::Arc,
};
use tauri::{AppHandle, Manager};
use usbpool_core::v6::superblock::SuperblockV6;
use usbpool_core::{
    CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, PoolMetadata, RaidMode, ScannedPool,
};
use usbpool_win::{
    admin::{AdminOp, AdminOpResult},
    mount_ops::{validate_ntfs_format, volume_cluster_bytes, DEFAULT_NTFS_CLUSTER_BYTES},
    volumes,
    volumes::VolumeInfo,
};
use uuid::Uuid;

pub(super) fn roots(p: &RegisteredPool) -> usbpool_core::Result<Vec<PathBuf>> {
    usbpool_core::resolve_pool_members(&p.meta_dir, &[], &[])
}

fn require_v6_format(version: u32) -> Result<()> {
    if version != usbpool_core::config::FORMAT_VERSION_V6 {
        return Err(t(
            &format!("지원하지 않는 풀 포맷 버전 {version}입니다."),
            &format!("Unsupported pool format version {version}."),
        )
        .into_owned());
    }
    Ok(())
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

pub(super) fn registration(
    m: &PoolMetadata,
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
        reserve_percent: Some(m.reserve_percent),
        cache_mode: m.cache_mode,
        ram_cache_mb,
        cache_mb,
        compression: m.compression,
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
            require_v6_format(scanned.format_version)?;
            let member_roots: Vec<_> = scanned
                .found_members
                .iter()
                .map(|member| member.root.clone())
                .collect();
            let inventory = volumes::list_volumes(true).unwrap_or_default();
            let metadata = PoolEngine::inspect_with_meta(&member_roots, Some(&scanned.meta_dir))
                .map_err(|error| {
                    let labels = scanned
                        .found_members
                        .iter()
                        .map(|member| {
                            let guid = member.volume_name.as_deref();
                            let volume = guid.and_then(|guid| {
                                inventory
                                    .iter()
                                    .find(|v| v.volume_guid.eq_ignore_ascii_case(guid))
                            });
                            (
                                member.member_id,
                                describe_member(
                                    Some(member.member_id),
                                    volume,
                                    "",
                                    Some(&member.root),
                                    guid,
                                ),
                            )
                        })
                        .collect();
                    format_pool_error(&error, &labels)
                })?
                .metadata;
            if metadata.pool_id != pool_id {
                return Err(t(
                    "풀 정보가 스캔 이후에 변경됐어요.",
                    "Pool details changed since the scan.",
                )
                .into_owned());
            }
            require_v6_format(metadata.format_version)?;
            ensure_new_registration(&config, &metadata.pool_id, Some(&metadata.meta_dir))?;
            let mount_point = drive_point(&config, drive_letter)?;
            let pool = registration(&metadata, mount_point, auto_mount, MountMode::Disk);
            state.update_config(|cfg| {
                for member in scanned.found_members {
                    if let Some(guid) = member.volume_name {
                        let record = cfg
                            .volume_registry
                            .entry(guid.to_ascii_lowercase())
                            .or_default();
                        if let Some(volume) = inventory.iter().find(|v| {
                            v.volume_guid.eq_ignore_ascii_case(&guid) && !v.label.trim().is_empty()
                        }) {
                            record.last_label = volume.label.clone();
                        }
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

#[derive(Serialize)]
pub struct FormatPoolResult {
    pub warning: Option<String>,
}

struct PoolFormatMember {
    id: u32,
    guid: String,
    label: String,
    cluster_bytes: u32,
    folder: PathBuf,
    concurrency_group: Option<String>,
    concurrency_limit: Option<usize>,
}

fn pool_format_concurrency(
    config: &GuiConfig,
    topology: &volumes::MemberUsbTopology,
    id: u32,
    detected_hub: Option<&str>,
) -> (Option<String>, Option<usize>) {
    let hub = topology
        .member_external_hubs
        .get(&id)
        .map(String::as_str)
        .or(detected_hub);
    hub.map(str::trim)
        .filter(|hub| !hub.is_empty())
        .and_then(|hub| {
            config.hub_write_limits.iter().find_map(|(key, &limit)| {
                (key.trim().eq_ignore_ascii_case(hub) && limit > 0)
                    .then(|| (Some(hub.to_ascii_uppercase()), Some(limit)))
            })
        })
        .unwrap_or_default()
}

fn validate_pool_format_members(pool_id: &str, members: &[(u32, SuperblockV6)]) -> Result<()> {
    let Some((_, first)) = members.first() else {
        return Err(t(
            "연결된 멤버를 찾을 수 없어요.",
            "No connected member found.",
        )
        .into_owned());
    };
    let mut ids = BTreeSet::new();
    let minimum = if first.raid_mode == RaidMode::Raid5 {
        2
    } else {
        1
    };
    for (id, block) in members {
        if !ids.insert(*id) {
            return Err(format!("{} {id}", t("중복 멤버 ID", "Duplicate member ID")));
        }
        if block.pool_id_string() != pool_id
            || block.member_id != *id
            || block.raid_mode != first.raid_mode
            || block.member_count != first.member_count
            || block.member_uuids_hash != first.member_uuids_hash
            || !(minimum..=256).contains(&block.member_count)
            || *id >= block.member_count
        {
            return Err(format!(
                "{} {id}",
                t("멤버 정보 불일치", "Inconsistent member metadata")
            ));
        }
    }
    let missing_ids: Vec<_> = first
        .member_ids()
        .into_iter()
        .filter(|id| !ids.contains(id))
        .collect();
    if !missing_ids.is_empty() {
        return Err(format!(
            "{} {missing_ids:?}",
            t("누락된 멤버 ID", "Missing member IDs")
        ));
    }
    Ok(())
}

fn pool_format_batch(
    pool_id: &str,
    members: &[PoolFormatMember],
    storage_paths: &[PathBuf],
    backend_paths: Vec<PathBuf>,
) -> Vec<AdminOp> {
    let mut ops = Vec::with_capacity(members.len() * 2 + 1);
    for m in members {
        ops.push(AdminOp::FormatPoolMemberNtfs {
            volume_guid: m.guid.clone(),
            expected_pool_id: pool_id.to_owned(),
            expected_member_id: m.id,
            label: m.label.clone(),
            cluster_bytes: m.cluster_bytes,
            storage_paths: storage_paths.to_vec(),
            concurrency_group: m.concurrency_group.clone(),
            concurrency_limit: m.concurrency_limit,
        });
        ops.push(AdminOp::MountToFolder {
            volume_guid: m.guid.clone(),
            folder: m.folder.clone(),
        });
    }
    ops.push(AdminOp::ApplyProtection { backend_paths });
    ops
}

fn pool_format_mount_results(
    members: &[PoolFormatMember],
    results: &[AdminOpResult],
) -> Result<Vec<usbpool_win::mount_ops::MountSwitchResult>> {
    let mut formatted = Vec::new();
    let mut mounted = Vec::new();
    let mut errors = Vec::new();
    for (i, member) in members.iter().enumerate() {
        for (stage, (name, result)) in [
            (t("포맷", "Format"), results.get(i * 2)),
            (t("마운트", "Mount"), results.get(i * 2 + 1)),
        ]
        .into_iter()
        .enumerate()
        {
            match (stage, result) {
                (0, Some(AdminOpResult::FormatNtfs)) => formatted.push(member.id),
                (1, Some(AdminOpResult::MountToFolder(switched))) => {
                    mounted.push((member.id, switched.clone()));
                }
                (_, Some(AdminOpResult::Error(error) | AdminOpResult::Skipped(error))) => {
                    errors.push(format!("{name} · {} · {error}", member.id));
                }
                _ => errors.push(format!(
                    "{name} · {} · {}",
                    member.id,
                    t("결과를 확인할 수 없어요.", "Result unavailable.")
                )),
            }
        }
    }
    if errors.is_empty() {
        return Ok(mounted.into_iter().map(|(_, mount)| mount).collect());
    }
    let mounted: Vec<_> = mounted.into_iter().map(|(id, _)| id).collect();
    let summary = if is_ko() {
        format!("포맷 완료 멤버 {formatted:?}, 마운트 완료 멤버 {mounted:?}.")
    } else {
        format!("Formatted member IDs {formatted:?}, mounted member IDs {mounted:?}.")
    };
    Err(format!("{summary} {}", errors.join(" / ")))
}

fn pool_format_meta_files(cfg: &GuiConfig, pool: &RegisteredPool) -> Result<Vec<PathBuf>> {
    let dir = validate_deletable_meta_dir(cfg, &pool.meta_dir, Some(&pool.pool_id))?;
    if !dir
        .parent()
        .is_some_and(|p| same_storage_path(p, &normalized_storage_path(&cfg.pool_root)))
    {
        return Err(t(
            "메타데이터 폴더는 풀 저장소 바로 아래에 있어야 해요.",
            "The metadata folder must be directly under the pool storage root.",
        )
        .into_owned());
    }
    let mut files = Vec::new();
    let names = [
        usbpool_core::v6::meta_db::META_DB_FILE,
        usbpool_core::v6::stage::STAGE_FILE,
    ]
    .into_iter()
    .flat_map(|db| ["", "-wal", "-shm", "-journal"].map(|suffix| format!("{db}{suffix}")))
    .chain(["redo_v6.log".to_owned(), "pool_v6.lock".to_owned()]);
    for name in names {
        let path = dir.join(name);
        match fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_file() && !is_reparse_point(&meta) => files.push(path),
            Ok(_) => {
                return Err(format!(
                    "{} {}",
                    t(
                        "일반 메타데이터 파일이 필요해요.",
                        "Expected a regular metadata file."
                    ),
                    path.display()
                ))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.to_string()),
        }
    }
    Ok(files)
}

fn existing_pool_format_folder(root: &Path, folder: &Path, volume: &VolumeInfo) -> Option<PathBuf> {
    if folder.components().any(|part| part == Component::ParentDir) {
        return None;
    }
    let parent = folder.parent()?;
    if !contains_storage_path(
        &normalized_storage_path(root),
        &normalized_storage_path(parent),
    ) || !contains_storage_path(root, &std::path::absolute(parent).ok()?)
        || folder_name(folder.file_name()?.to_str()?).ok()? != folder.file_name()?.to_str()?
        || volumes::verify_ntfs_mount_root(parent).is_err()
    {
        return None;
    }
    match volumes::mount_point_volume_guid(folder) {
        Ok(guid) if guid.eq_ignore_ascii_case(&volume.volume_guid) => Some(folder.to_owned()),
        Ok(_) => None,
        Err(_) => match fs::symlink_metadata(folder) {
            Ok(meta) if real_directory(&meta) && fs::read_dir(folder).ok()?.next().is_none() => {
                Some(folder.to_owned())
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Some(folder.to_owned()),
            _ => None,
        },
    }
}

fn parse_pool_format_progress(
    event: &str,
    members: &[PoolFormatMember],
    done: &mut BTreeSet<u32>,
) -> Option<(&'static str, String, u64, u64)> {
    match event {
        "uac_wait" => {
            return Some((
                "uac_wait",
                t(
                    "UAC 관리자 승인을 기다리고 있어요",
                    "Waiting for administrator approval",
                )
                .into_owned(),
                0,
                0,
            ))
        }
        "pool_format_protect" => {
            return Some((
                "protect",
                t("보호 규칙 적용 중", "Applying protection rules").into_owned(),
                0,
                0,
            ))
        }
        _ => {}
    }
    let (step, id) = event.split_once(':')?;
    let id = id.parse::<u32>().ok()?;
    let member = members.iter().find(|member| member.id == id)?;
    let (ko, en) = match step {
        "pool_format_verify" => ("확인 중", "Verifying"),
        "pool_format_ntfs" => ("빠른 NTFS 포맷 중", "Quick-formatting as NTFS"),
        "pool_format_mount" => ("폴더 재마운트 중", "Remounting"),
        "pool_format_member_done" => {
            done.insert(id);
            ("완료", "Completed")
        }
        _ => return None,
    };
    let completed = done.len() as u64;
    let total = members.len() as u64;
    let number = u64::from(id) + 1;
    let label = &member.label;
    let phase = if is_ko() {
        format!("{label} (멤버 {number}) {ko} ({completed}/{total})")
    } else {
        format!("{en} {label} (member {number}) ({completed}/{total})")
    };
    Some(("format_members", phase, completed, total))
}

fn format_pool_members(
    app: &AppHandle,
    state: &AppState,
    job: &Job<'_>,
    pool: &RegisteredPool,
) -> Result<FormatPoolResult> {
    job.progress_step(
        app,
        "prepare",
        &t("멤버 USB 확인 중", "Checking member USB drives"),
        0,
        0,
        false,
    );
    let pool_id = &pool.pool_id;
    let parsed_pool_id = fallible(Uuid::parse_str(pool_id))?;
    let config = state.config();
    let meta_files = pool_format_meta_files(&config, pool)?;
    let mount_root = mount_root(&config.mount_root)?;
    let (ram_cache_bytes, max_cache_bytes) = pool_cache_bytes(pool.ram_cache_mb, pool.cache_mb)?;
    let mut selected: Vec<_> = fallible(volumes::list_volumes(true))?
        .into_iter()
        .filter(|v| {
            v.pool_membership
                .as_ref()
                .is_some_and(|m| m.pool_id == *pool_id)
        })
        .collect();
    let member_id = |v: &VolumeInfo| v.pool_membership.as_ref().unwrap().member_id;
    selected.sort_by_key(member_id);
    let blocks = selected
        .iter()
        .map(|v| {
            let block = fallible(SuperblockV6::read_member_root(Path::new(&v.volume_guid)))?;
            Ok((member_id(v), block))
        })
        .collect::<Result<Vec<_>>>()?;
    validate_pool_format_members(pool_id, &blocks)?;
    let first = &blocks[0].1;
    let raid_mode = pool.raid_mode.unwrap_or(first.raid_mode);
    let stored_config: Value = fallible(serde_json::from_str(&first.config_json))?;
    let reserve_percent = pool.reserve_percent.unwrap_or_else(|| {
        stored_config["reserve_percent"]
            .as_u64()
            .unwrap_or(0)
            .min(50) as u8
    });
    if raid_mode != first.raid_mode
        || reserve_percent > 50
        || pool.name.trim().is_empty()
        || pool.name.len() > 64
    {
        return Err(t(
            "풀 설정을 확인해 주세요.",
            "The pool settings are inconsistent or invalid.",
        )
        .into_owned());
    }
    let mut reserved = BTreeSet::new();
    let mut paths = storage_paths(&config);
    let member_paths = selected
        .iter()
        .map(|v| (member_id(v), PathBuf::from(&v.volume_guid)))
        .collect::<Vec<_>>();
    let topology = volumes::MemberUsbTopology::from_volumes_with_overrides(
        &member_paths,
        &selected,
        &config.volume_hub_overrides,
        |path| path.to_str().map(str::to_owned),
    );
    let mut members = Vec::with_capacity(selected.len());
    for v in &selected {
        let id = member_id(v);
        let cluster_bytes =
            volume_cluster_bytes(Path::new(&v.volume_guid)).unwrap_or(DEFAULT_NTFS_CLUSTER_BYTES);
        let label = if v.label.trim().is_empty()
            || validate_ntfs_format(&v.label, cluster_bytes).is_err()
        {
            format!("WUP{}", id + 1)
        } else {
            v.label.clone()
        };
        let existing = config
            .volume_record(&v.volume_guid)
            .and_then(|record| record.managed_mount_path.as_ref())
            .into_iter()
            .chain(&v.mount_folders)
            .filter_map(|folder| existing_pool_format_folder(&mount_root, folder, v))
            .find(|folder| reserved.insert(managed_mount_path_key(folder)));
        let folder = match existing {
            Some(folder) => folder,
            None => allocate_member_folder(
                &config,
                &mount_root,
                &format!("{}_m{}", pool.name, id + 1),
                v,
                &mut reserved,
            )?,
        };
        if let Some(parent) = folder.parent() {
            if !paths.iter().any(|path| same_storage_path(path, parent)) {
                paths.push(parent.to_owned());
            }
        }
        let (concurrency_group, concurrency_limit) =
            pool_format_concurrency(&config, &topology, id, v.usb_hub_id.as_deref());
        members.push(PoolFormatMember {
            id,
            guid: v.volume_guid.clone(),
            label,
            cluster_bytes,
            folder,
            concurrency_group,
            concurrency_limit,
        });
    }
    fallible(volumes::ensure_storage_paths_outside(&selected, &paths))?;

    // The GUI operation guard covers this instance. Respect the engine lock held by another process.
    let meta_lock = meta_files
        .iter()
        .find(|path| path.ends_with("pool_v6.lock"))
        .map(|path| {
            let lock = fallible(fs::OpenOptions::new().read(true).write(true).open(path))?;
            fallible(lock.try_lock())?;
            Ok::<_, String>(lock)
        })
        .transpose()?;
    let ops = pool_format_batch(
        pool_id,
        &members,
        &paths,
        vec![mount_root, config.pool_root.clone()],
    );
    let mut done = BTreeSet::new();
    if let Some((step, phase, completed, total)) =
        parse_pool_format_progress("uac_wait", &members, &mut done)
    {
        job.progress_step(app, step, &phase, completed, total, false);
    }
    let results = admin_with_partial_results_and_progress(state, ops, &mut |event| {
        if event == "progress_unavailable" {
            log(
                app,
                Level::Warn,
                t(
                    "관리자 헬퍼의 진행 기록을 읽을 수 없어요.",
                    "Could not read admin helper progress.",
                ),
            );
        } else if let Some((step, phase, completed, total)) =
            parse_pool_format_progress(event, &members, &mut done)
        {
            job.progress_step(app, step, &phase, completed, total, false);
        }
    })
    .map_err(|error| {
        format!(
            "{} {error}",
            t(
                "멤버별 포맷·마운트 상태를 확인할 수 없어요.",
                "Could not confirm the format and mount status of each member."
            )
        )
    })?;
    let mounts = pool_format_mount_results(&members, &results)?;
    for (m, switched) in members.iter().zip(&mounts) {
        let guid = volumes::mount_point_volume_guid(&m.folder);
        if managed_mount_path_key(&m.folder) != managed_mount_path_key(&switched.mount_folder)
            || !guid
                .as_ref()
                .is_ok_and(|guid| guid.eq_ignore_ascii_case(&switched.volume_guid))
        {
            return Err(format!(
                "{} {} · {} · {guid:?}",
                t(
                    "포맷 후 마운트를 확인할 수 없는 멤버 ID",
                    "Could not verify the mount after formatting member ID",
                ),
                m.id,
                m.folder.display()
            ));
        }
    }
    let warning = match results.get(members.len() * 2) {
        Some(AdminOpResult::ApplyProtection(report)) => {
            let warnings: Vec<_> = [
                report.search_error.as_deref(),
                report.compression_error.as_deref(),
            ]
            .into_iter()
            .flatten()
            .collect();
            (!warnings.is_empty()).then(|| warnings.join(" / "))
        }
        Some(AdminOpResult::Error(error) | AdminOpResult::Skipped(error)) => Some(error.clone()),
        _ => Some(
            t(
                "보호 규칙 적용 결과를 확인할 수 없어요.",
                "Could not confirm that protection rules were applied.",
            )
            .into_owned(),
        ),
    };
    if let Some(warning) = &warning {
        log(
            app,
            Level::Warn,
            format!(
                "{} · {warning}",
                t("보호 규칙 적용 경고", "Protection rule warning")
            ),
        );
    }

    job.progress_step(
        app,
        "init_pool",
        &t(
            "빈 풀 메타데이터 초기화 중",
            "Initializing empty pool metadata",
        ),
        0,
        0,
        false,
    );
    let files = pool_format_meta_files(&config, pool)?;
    // Keep the lock held while replacing the old databases. Close it before removing the lock file.
    for path in files.iter().filter(|path| !path.ends_with("pool_v6.lock")) {
        fallible(fs::remove_file(path))?;
    }
    drop(meta_lock);
    for path in files.iter().filter(|path| path.ends_with("pool_v6.lock")) {
        fallible(fs::remove_file(path))?;
    }
    let roots: Vec<_> = members.iter().map(|m| m.folder.join(".usbpool")).collect();
    fallible(PoolEngine::init(
        &roots,
        PoolInitOptions {
            pool_id_override: Some(parsed_pool_id),
            pool_name: pool.name.clone(),
            meta_dir: Some(pool.meta_dir.clone()),
            raid_mode,
            cache_mode: pool.cache_mode,
            ram_cache_bytes,
            max_cache_bytes,
            compression: pool.compression,
            reserve_percent,
            ..PoolInitOptions::default()
        },
    ))?;
    state.update_config(|cfg| {
        for (member, mount) in members.iter().zip(&mounts) {
            let letter = cfg
                .volume_record(&member.guid)
                .and_then(|record| record.original_drive_letter)
                .or(mount.previous_drive_letter);
            if !member.guid.eq_ignore_ascii_case(&mount.volume_guid) {
                if let Some(old) = cfg
                    .volume_registry
                    .get_mut(&member.guid.to_ascii_lowercase())
                {
                    old.last_pool_id = None;
                    old.last_member_id = None;
                    old.managed_mount_path = None;
                }
            }
            record_managed_mount(
                cfg,
                &mount.volume_guid,
                letter,
                &member.label,
                &mount.mount_folder,
            );
            let record = cfg.record(&mount.volume_guid, letter, &member.label);
            record.last_pool_id = Some(pool_id.clone());
            record.last_member_id = Some(member.id);
        }
    })?;
    Ok(FormatPoolResult { warning })
}

#[tauri::command]
pub async fn format_pool(
    app: AppHandle,
    pool_id: String,
    confirmation: String,
    job_id: String,
) -> Result<FormatPoolResult> {
    require_unexpired()?;
    background("format_pool", move || {
        let state = app.state::<AppState>();
        let job = state.job(job_id)?;
        let _guard = state.begin_operation()?;
        let pool = offline(&state, &pool_id)?;
        if confirmation.trim().is_empty() || confirmation != pool.name {
            return Err(
                t("풀 이름이 일치하지 않습니다.", "Pool name does not match.").into_owned(),
            );
        }
        log(
            &app,
            Level::Info,
            format!(
                "{} · {}",
                t("풀 포맷을 시작했어요.", "Formatting pool."),
                pool.name
            ),
        );
        let result = format_pool_members(&app, &state, &job, &pool);
        log_result(
            &app,
            &result,
            t("풀을 포맷했어요.", "Pool formatted."),
            std::borrow::Cow::Owned(format!(
                "{} · {}",
                t("풀 포맷 실패", "Unable to format pool"),
                pool.name
            )),
        );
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
            match fs::symlink_metadata(target.join(usbpool_core::v6::meta_db::META_DB_FILE)) {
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
            let inventory = volumes::list_volumes(true).unwrap_or_default();
            let labels = pool_member_labels(&pool, &config, &inventory, &[]);
            let report = usbpool_core::rebuild_meta_from_members(&roots, &target, false)
                .map_err(|error| format_pool_error(&error, &labels))?;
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
            root.join(format!("{archive_name}.bin"))
        };
        match fs::rename(&source, &archive) {
            Ok(()) => released += 1,
            Err(error) => {
                failed += 1;
                let device = describe_member(
                    Some(membership.member_id),
                    Some(&v),
                    "",
                    Some(&path),
                    Some(&v.volume_guid),
                );
                log(app, Level::Warn, member_error(&device, error.to_string()));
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
    #[serde(default = "default_cluster_bytes")]
    cluster_bytes: u32,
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

pub(super) fn save_pool_cache(
    state: &AppState,
    id: &str,
    ram_cache_mb: u64,
    cache_mb: u64,
    auto_mount: Option<bool>,
    compression: Option<CompressionCodec>,
    cache_mode: Option<CacheMode>,
    drive_letter: Option<char>,
    mount_mode: Option<MountMode>,
    reserve_percent: Option<u8>,
) -> Result<()> {
    pool_cache_bytes(ram_cache_mb, cache_mb)?;
    if reserve_percent.is_some_and(|percent| percent > 50) {
        return Err(t(
            "수명 보호 예약 비율은 0–50% 사이여야 해요.",
            "Endurance reserve must be between 0% and 50%.",
        )
        .into_owned());
    }
    let runtime_locked = state.mounts.lock_recover().contains_key(id)
        || state.mounting.lock_recover().contains(id)
        || state.draining.lock_recover().contains(id);
    state.try_update_config_if_changed(|config| {
        let index = config
            .pools
            .iter()
            .position(|pool| pool.pool_id == id)
            .ok_or_else(|| {
                t("등록된 풀을 찾을 수 없어요.", "Registered pool not found.").into_owned()
            })?;
        if runtime_locked {
            let current = &config.pools[index];
            let cache_or_mode_changed = ram_cache_mb != current.ram_cache_mb
                || cache_mb != current.cache_mb
                || cache_mode.is_some_and(|mode| mode != current.cache_mode)
                || mount_mode.is_some_and(|mode| mode != current.mount_mode);
            if cache_or_mode_changed {
                return Err(t(
                    "마운트 모드와 캐시 설정을 바꾸려면 먼저 풀을 안전 언마운트해 주세요.",
                    "Safely unmount the pool before changing mount mode or cache settings.",
                )
                .into_owned());
            }
        }
        if let Some(letter) = drive_letter.map(|letter| letter.to_ascii_uppercase()) {
            let point = format!("{letter}:");
            if !config.pools[index].mount_point.eq_ignore_ascii_case(&point) {
                if runtime_locked {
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
        pool.auto_mount = auto_mount.unwrap_or(pool.auto_mount);
        pool.mount_mode = mount_mode.unwrap_or(pool.mount_mode);
        pool.compression = compression.unwrap_or(pool.compression);
        pool.cache_mode = cache_mode.unwrap_or(pool.cache_mode);
        if let Some(percent) = reserve_percent {
            pool.reserve_percent = Some(percent);
        }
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
    auto_mount: Option<bool>,
    compression: Option<CompressionCodec>,
    cache_mode: Option<CacheMode>,
    drive_letter: Option<char>,
    mount_mode: Option<MountMode>,
    reserve_percent: Option<u8>,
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
            auto_mount,
            compression,
            cache_mode,
            drive_letter,
            mount_mode,
            reserve_percent,
        )?;
        let active = state
            .mounts
            .lock_recover()
            .get(&pool_id)
            .map(|mount| (Arc::clone(&mount.engine), Arc::clone(&mount.member_labels)));
        let reserve_result = if let (Some((engine, labels)), Some(percent)) = (&active, reserve_percent) {
            engine
                .set_reserve_percent(percent)
                .map_err(|error| {
                    let message = t(
                        "풀 설정은 저장됐지만 현재 마운트에 수명 보호 예약을 적용하지 못했어요.",
                        "Pool settings were saved, but the endurance reserve could not be applied to the mounted pool.",
                    );
                    format!("{message} {}", format_pool_error(&error, labels))
                })
        } else {
            Ok(())
        };
        changed(&app);
        reserve_result?;
        Ok(active.is_some())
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
        require_v6_format(version)?;
    }
    match raid {
        RaidMode::Raid5 if !(2..=256).contains(&members) => {
            return Err(t(
                "v6 RAID 5에는 USB가 2~256대 필요해요.",
                "v6 RAID 5 requires 2–256 USB volumes.",
            )
            .into_owned());
        }
        RaidMode::Raid0 if !(1..=256).contains(&members) => {
            return Err(t(
                "v6 RAID 0에는 USB가 1~256대 필요해요.",
                "v6 RAID 0 requires 1–256 USB volumes.",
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
    fallible(usbpool_win::mount_ops::validate_ntfs_format(
        "",
        req.cluster_bytes,
    ))?;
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
                execute_members(&app, &state, &job, &members, vec![root, meta.clone()], req.cluster_bytes)?;
            job.progress(
                &app,
                &t("풀 메타데이터 초기화", "Initializing pool metadata"),
                0,
                0,
                false,
            );
            let roots: Vec<_> = members.iter().map(|m| m.folder.join(".usbpool")).collect();
            let metadata = PoolEngine::init(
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
            let pool = registration(&metadata, mount_point, req.auto_mount, req.mount_mode);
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

#[cfg(test)]
mod format_tests {
    use super::*;

    #[test]
    fn pool_format_progress_counts_distinct_completed_mounts() {
        let members = [0, 2].map(|id| PoolFormatMember {
            id,
            guid: String::new(),
            label: format!("WUP{}", id + 1),
            cluster_bytes: DEFAULT_NTFS_CLUSTER_BYTES,
            folder: PathBuf::new(),
            concurrency_group: None,
            concurrency_limit: None,
        });
        let mut done = BTreeSet::new();
        for (event, expected_step, expected_completed, expected_total) in [
            ("uac_wait", "uac_wait", 0, 0),
            ("pool_format_verify:2", "format_members", 0, 2),
            ("pool_format_ntfs:2", "format_members", 0, 2),
            ("pool_format_mount:2", "format_members", 0, 2),
            ("pool_format_member_done:2", "format_members", 1, 2),
            ("pool_format_member_done:2", "format_members", 1, 2),
            ("pool_format_ntfs:0", "format_members", 1, 2),
            ("pool_format_member_done:0", "format_members", 2, 2),
            ("pool_format_protect", "protect", 0, 0),
        ] {
            let (step, phase, completed, total) =
                parse_pool_format_progress(event, &members, &mut done).unwrap();
            assert_eq!(
                (step, completed, total),
                (expected_step, expected_completed, expected_total)
            );
            if event.ends_with(":2") {
                assert!(phase.contains("WUP3"));
                assert!(phase.ends_with(&format!("({completed}/{total})")));
            }
        }
        for event in [
            "progress_unavailable",
            "other:2",
            "pool_format_ntfs:x",
            "pool_format_member_done:1",
        ] {
            assert!(parse_pool_format_progress(event, &members, &mut done).is_none());
        }
        assert_eq!(done, BTreeSet::from([0, 2]));
    }

    #[test]
    fn pool_format_requires_every_member_once() {
        let pool_id = Uuid::new_v4();
        let block = |id| SuperblockV6 {
            flags: 0,
            pool_id: *pool_id.as_bytes(),
            pool_name: "pool".into(),
            raid_mode: RaidMode::Raid0,
            member_id: id,
            member_uuid: [id as u8; 16],
            member_count: 2,
            member_uuids_hash: [0; 32],
            pool_gen: 0,
            member_gen: 0,
            meta_snapshot_gen: 0,
            meta_snapshot_sha256: [0; 32],
            config_json: "{}".into(),
        };
        let id = pool_id.to_string();
        assert!(validate_pool_format_members(&id, &[(0, block(0)), (1, block(1))]).is_ok());
        assert!(validate_pool_format_members(&id, &[(0, block(0))])
            .unwrap_err()
            .contains("[1]"));
        assert!(validate_pool_format_members(&id, &[(0, block(0)), (0, block(0))]).is_err());
        assert!(validate_pool_format_members(&id, &[(0, block(0)), (2, block(2))]).is_err());
    }

    #[test]
    fn pool_format_concurrency_resolves_manual_hub_and_configured_limits() {
        let mut config = GuiConfig::default();
        config
            .volume_hub_overrides
            .insert("vOlUmE-a".into(), " Manual Hub ".into());
        config.hub_write_limits.insert("manual hub".into(), 1);
        config.hub_write_limits.insert("DETECTED HUB".into(), 2);
        let volume: VolumeInfo = serde_json::from_value(json!({
            "volume_guid": "Volume-A",
            "mount_folders": [],
            "access_paths": [],
            "label": "WUP1",
            "filesystem": "NTFS",
            "drive_type": "Removable",
            "bus_type": "Usb",
            "product_name": "Test USB",
            "total_bytes": 1,
            "free_bytes": 1,
            "has_media": true,
            "is_system_protected": false,
            "disk_only": false
        }))
        .unwrap();
        let topology = volumes::MemberUsbTopology::from_volumes_with_overrides(
            &[(0, PathBuf::from(&volume.volume_guid))],
            &[volume],
            &config.volume_hub_overrides,
            |path| Some(path.to_string_lossy().into_owned()),
        );
        assert_eq!(
            pool_format_concurrency(&config, &topology, 0, Some("detected hub")),
            (Some("MANUAL HUB".into()), Some(1)),
        );
        assert_eq!(
            pool_format_concurrency(&config, &topology, 1, Some(" detected hub ")),
            (Some("DETECTED HUB".into()), Some(2)),
        );
        assert_eq!(
            pool_format_concurrency(&config, &topology, 2, Some("unlimited hub")),
            (None, None),
        );
    }

    #[test]
    fn pool_format_batch_requires_a_result_for_each_mount() {
        let members = [PoolFormatMember {
            id: 0,
            guid: "volume".into(),
            label: "WUP1".into(),
            cluster_bytes: 4096,
            folder: PathBuf::from("pool_m1"),
            concurrency_group: Some("HUB A".into()),
            concurrency_limit: Some(1),
        }];
        let ops = pool_format_batch("pool", &members, &[], vec![]);
        assert!(matches!(
            ops.as_slice(),
            [
                AdminOp::FormatPoolMemberNtfs {
                    expected_member_id: 0,
                    concurrency_group: Some(group),
                    concurrency_limit: Some(1),
                    ..
                },
                AdminOp::MountToFolder { .. },
                AdminOp::ApplyProtection { .. },
            ] if group == "HUB A"
        ));
        assert!(pool_format_mount_results(&members, &[AdminOpResult::FormatNtfs]).is_err());
        assert!(pool_format_mount_results(
            &members,
            &[
                AdminOpResult::FormatNtfs,
                AdminOpResult::Error("offline volume".into())
            ]
        )
        .unwrap_err()
        .contains("offline volume"));
    }
}
