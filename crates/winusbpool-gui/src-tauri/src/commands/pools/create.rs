use super::super::config::{drive_point, mount_root};
use super::super::errors::{describe_member, format_pool_error};
use super::super::mount::{mount_locked, mount_with_log};
use super::super::volume_ops::{
    allocate_member_folder, execute_members, folder_name, prepare_format, reviewed_volume,
    storage_paths, NewMember,
};
use super::super::volumes::volume;
use super::super::{background, background_logged, changed, member_error, require_unexpired};
use super::register::registration;
use super::{require_v6_format, CreatePool};
use crate::config::{GuiConfig, MountMode, MIB};
use crate::i18n::{is_ko, t};
use crate::state::{AppState, RecoverLock};
use crate::{fallible, Result};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::Arc;
use tauri::{AppHandle, Manager};
use usbpool_core::{CacheMode, CompressionCodec, PoolEngine, PoolInitOptions, RaidMode};
use usbpool_win::volumes;
use usbpool_win::volumes::VolumeInfo;
use uuid::Uuid;

pub(in crate::commands) fn validate_create_pool_request(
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

pub(super) fn pool_cache_bytes(ram_cache_mb: u64, cache_mb: u64) -> Result<(u64, u64)> {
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

pub(in crate::commands) fn save_pool_cache(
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
            if compression.is_some_and(|codec| codec != current.pending_compression.unwrap_or(current.compression)) {
                return Err(t(
                    "압축 설정을 바꾸려면 먼저 풀을 안전 언마운트해 주세요.",
                    "Safely unmount the pool before changing compression.",
                ).into_owned());
            }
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
        if let Some(codec) = compression.filter(|_| !runtime_locked) {
            pool.pending_compression = (codec != pool.compression).then_some(codec);
        }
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

pub(in crate::commands) fn validate_member_disks(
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

pub(in crate::commands) fn new_pool_name<'a>(config: &GuiConfig, name: &'a str) -> Result<&'a str> {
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

pub(in crate::commands) fn ensure_unassigned_members(selected: &[VolumeInfo]) -> Result<()> {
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

pub(in crate::commands) fn validate_creation_format(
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
