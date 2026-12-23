use super::super::config::mount_root;
use super::super::errors::{format_pool_error, pool_member_labels};
use super::super::volume_ops::{
    admin_with_partial_results_and_progress, allocate_member_folder, folder_name,
    managed_mount_path_key, record_managed_mount, storage_paths,
};
use super::super::{background, background_logged, changed, log_result, require_unexpired};
use super::create::pool_cache_bytes;
use super::offline;
use super::storage::{
    contains_storage_path, is_reparse_point, normalized_storage_path, real_directory,
    same_storage_path, validate_deletable_meta_dir,
};
use crate::config::{GuiConfig, RegisteredPool};
use crate::i18n::{is_ko, t};
use crate::log::{log, Level};
use crate::state::{AppState, Job};
use crate::{fallible, Result};
use serde::Serialize;
#[cfg(test)]
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeSet;
use std::path::{Component, Path, PathBuf};
use std::{fs, io};
use tauri::{AppHandle, Manager};
use usbpool_core::v6::superblock::SuperblockV6;
use usbpool_core::{PoolEngine, PoolInitOptions, RaidMode};
use usbpool_win::admin::{AdminOp, AdminOpResult};
use usbpool_win::mount_ops::{
    validate_ntfs_format, volume_cluster_bytes, DEFAULT_NTFS_CLUSTER_BYTES,
};
use usbpool_win::volumes;
use usbpool_win::volumes::VolumeInfo;
use uuid::Uuid;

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
    let compression = pool.pending_compression.unwrap_or(pool.compression);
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
            compression,
            reserve_percent,
            ..PoolInitOptions::default()
        },
    ))?;
    state.update_config(|cfg| {
        if let Some(pool) = cfg.pools.iter_mut().find(|pool| pool.pool_id == *pool_id) {
            pool.compression = compression;
            pool.pending_compression = None;
        }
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
