use std::{
    collections::{BTreeSet, VecDeque},
    fs,
    path::{Component, Path, PathBuf, Prefix},
    sync::{atomic::Ordering, Arc},
    thread,
    time::{Duration, Instant},
};

use serde::Deserialize;
use serde_json::{json, Value};
use tauri::{AppHandle, Emitter, Manager, State};
use usbpool_core::{
    AutoTierConfig, CacheMode, CompressionCodec, MemberTarget, NodeKind, PoolEngine,
    PoolInitOptions, PoolManifest, PoolOpenOptions, TransferProgress,
};
use usbpool_fs::{MountOptions, MountedPool};
use usbpool_win::{
    admin::{run_admin_batch, AdminBatchRequest, AdminOp, AdminOpResult},
    backup::{backup_volume_data, inspect_existing_data, ExistingDataReport, UserDataCounts},
    mount_ops::validate_exfat_format,
    protection::{default_meta_root, ProtectionStatus},
    startup,
    volumes::{self, BusKind, DriveKind, VolumeInfo},
};
use uuid::Uuid;

use crate::{
    config::{GuiConfig, RegisteredPool},
    fallible,
    state::{ActiveMount, AppState, Job, SpaceSnapshot},
    tray, Result,
};

async fn background<T: Send + 'static>(
    task: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    fallible(tauri::async_runtime::spawn_blocking(task).await)?
}

fn changed(app: &AppHandle) {
    let _ = app.emit("pool://changed", ());
    if let Err(error) = tray::refresh_tray_menu(app) {
        let _ = app.emit("app://error", error.to_string());
    }
}

#[tauri::command]
pub fn get_config(state: State<'_, AppState>) -> GuiConfig {
    state.config()
}

#[derive(Deserialize)]
pub struct Settings {
    mount_root: PathBuf,
    backup_root: PathBuf,
    theme: String,
    minimize_to_tray: bool,
    launch_on_startup: bool,
}

fn directory(path: &Path) -> Result<PathBuf> {
    let mut parts = path.components();
    if !matches!(parts.next(), Some(Component::Prefix(p)) if matches!(p.kind(), Prefix::Disk(_)))
        || parts.next() != Some(Component::RootDir)
        || parts.clone().next().is_none()
        || !parts.all(|part| matches!(part, Component::Normal(_)))
    {
        return Err("로컬 드라이브의 하위 폴더를 입력해 주세요.".into());
    }
    fallible(std::path::absolute(path))
}

fn mount_root(path: &Path) -> Result<PathBuf> {
    let path = directory(path)?;
    fallible(volumes::verify_ntfs_mount_root(&path))?;
    Ok(path)
}

#[tauri::command]
pub async fn validate_mount_root(path: PathBuf) -> Result<()> {
    background(move || mount_root(&path).map(drop)).await
}

#[tauri::command]
pub async fn save_config(app: AppHandle, settings: Settings) -> Result<GuiConfig> {
    background(move || {
        let state = app.state::<AppState>();
        let _guard = state.begin_operation()?;
        let mount_root = mount_root(&settings.mount_root)?;
        let backup_root = directory(&settings.backup_root)?;
        let previous = state.config();
        if !matches!(settings.theme.as_str(), "dark" | "light") {
            return Err("지원하지 않는 테마예요.".into());
        }
        let startup_changed = previous.launch_on_startup != settings.launch_on_startup;
        let set_startup = |enabled| -> Result<()> {
            if enabled {
                fallible(startup::set_startup(&fallible(std::env::current_exe())?))
            } else {
                fallible(startup::remove_startup())
            }
        };
        if startup_changed {
            set_startup(settings.launch_on_startup)?;
        }
        let saved = state.update_config(|config| {
            config.mount_root = mount_root;
            config.backup_root = backup_root;
            config.theme = settings.theme;
            config.minimize_to_tray = settings.minimize_to_tray;
            config.launch_on_startup = settings.launch_on_startup;
        });
        if startup_changed && saved.is_err() {
            set_startup(previous.launch_on_startup)?;
        }
        saved
    })
    .await
}

fn available_letters(config: &GuiConfig) -> Vec<char> {
    volumes::available_drive_letters()
        .into_iter()
        .filter(|letter| {
            !config
                .pools
                .iter()
                .any(|pool| pool.mount_point.eq_ignore_ascii_case(&format!("{letter}:")))
        })
        .collect()
}

#[tauri::command]
pub fn get_available_drive_letters(state: State<'_, AppState>) -> Vec<char> {
    available_letters(&state.config())
}

fn drive_point(config: &GuiConfig, letter: char) -> Result<String> {
    let letter = letter.to_ascii_uppercase();
    available_letters(config)
        .contains(&letter)
        .then(|| format!("{letter}:"))
        .ok_or_else(|| "사용 가능한 드라이브 문자를 선택해 주세요.".into())
}

pub fn explorer(mount_point: &str) -> Result<()> {
    fallible(
        std::process::Command::new("explorer.exe")
            .arg(format!("{mount_point}\\"))
            .spawn(),
    )?;
    Ok(())
}

#[tauri::command]
pub fn open_in_explorer(state: State<'_, AppState>, pool_id: String) -> Result<()> {
    let active = state.mounts.lock().unwrap();
    explorer(
        &active
            .get(&pool_id)
            .ok_or("풀을 먼저 마운트해 주세요.")?
            .mount_point,
    )
}

fn usb(v: &VolumeInfo) -> bool {
    matches!(v.bus_type, BusKind::Usb | BusKind::Sd | BusKind::Mmc)
        || v.drive_type == DriveKind::Removable
}

#[tauri::command]
pub async fn list_volumes(include_empty_readers: bool) -> Result<Vec<VolumeInfo>> {
    background(move || {
        Ok(fallible(volumes::list_volumes(include_empty_readers))?
            .into_iter()
            .filter(usb)
            .collect())
    })
    .await
}

fn volume(guid: &str) -> Result<VolumeInfo> {
    let v = fallible(volumes::resolve_volume(guid))?;
    if !v.volume_guid.eq_ignore_ascii_case(guid) || !v.has_media {
        return Err("연결된 볼륨의 GUID가 필요해요.".into());
    }
    Ok(v)
}

#[tauri::command]
pub async fn inspect_volume_data(volume_guid: String) -> Result<ExistingDataReport> {
    background(move || {
        let v = volume(&volume_guid)?;
        fallible(inspect_existing_data(Path::new(&v.volume_guid)))
    })
    .await
}

fn admin(operations: Vec<AdminOp>) -> Result<Vec<AdminOpResult>> {
    let count = operations.len();
    let response = fallible(run_admin_batch(
        &fallible(std::env::current_exe())?,
        &AdminBatchRequest { operations },
    ))?;
    if response.results.len() != count {
        return Err("관리자 헬퍼의 응답 수가 올바르지 않아요.".into());
    }
    Ok(response.results)
}

fn admin_one(op: AdminOp) -> Result<AdminOpResult> {
    match admin(vec![op])?.remove(0) {
        AdminOpResult::Error(error) => Err(error),
        result => Ok(result),
    }
}

fn folder_name(value: &str) -> Result<&str> {
    let name = value.trim();
    let device = name
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_ascii_uppercase();
    let numbered = ["COM", "LPT"].iter().any(|prefix| {
        device.strip_prefix(prefix).is_some_and(|s| {
            matches!(
                s,
                "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
    });
    if name.is_empty()
        || name.encode_utf16().count() > 80
        || name.ends_with('.')
        || name
            .chars()
            .any(|ch| ch.is_control() || r#"\/:*?"<>|%"#.contains(ch))
        || matches!(
            device.as_str(),
            "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
        )
        || numbered
    {
        return Err("Windows 폴더 이름으로 사용할 수 있는 이름을 입력해 주세요.".into());
    }
    Ok(name)
}

fn ensure_mount_switchable(state: &AppState, v: &VolumeInfo) -> Result<()> {
    fallible(v.ensure_mutable())?;
    if !usb(v) {
        return Err("USB 또는 이동식 볼륨을 선택해 주세요.".into());
    }
    if let Some(membership) = &v.pool_membership {
        if state
            .mounts
            .lock()
            .unwrap()
            .contains_key(&membership.pool_id)
            || state.draining.lock().unwrap().contains(&membership.pool_id)
        {
            return Err(
                "풀이 마운트된 상태에서는 마운트 경로를 바꿀 수 없어요. 먼저 안전 언마운트해 주세요."
                    .into(),
            );
        }
    }
    Ok(())
}

fn folder_target(root: &Path, name: &str, v: &VolumeInfo) -> Result<PathBuf> {
    let folder = root.join(folder_name(name)?);
    if let Ok(guid) = volumes::mount_point_volume_guid(&folder) {
        return if guid.eq_ignore_ascii_case(&v.volume_guid) {
            Ok(folder)
        } else {
            Err(format!(
                "다른 볼륨이 사용 중인 폴더예요. {}",
                folder.display()
            ))
        };
    }
    match fs::symlink_metadata(&folder) {
        Ok(meta)
            if meta.is_dir()
                && !meta.is_symlink()
                && fallible(fs::read_dir(&folder))?.next().is_none() =>
        {
            Ok(folder)
        }
        Ok(_) => Err(format!(
            "비어 있는 일반 폴더가 필요해요. {}",
            folder.display()
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(folder),
        Err(error) => Err(error.to_string()),
    }
}

#[tauri::command]
pub async fn switch_volume_to_folder(
    app: AppHandle,
    volume_guid: String,
    folder_name: Option<String>,
) -> Result<PathBuf> {
    background(move || {
        let state = app.state::<AppState>();
        let _guard = state.begin_operation()?;
        let v = volume(&volume_guid)?;
        ensure_mount_switchable(&state, &v)?;
        let fallback = format!("usb-{}", &Uuid::new_v4().simple().to_string()[..8]);
        let folder = folder_target(
            &mount_root(&state.config().mount_root)?,
            folder_name.as_deref().unwrap_or(&fallback),
            &v,
        )?;
        state.update_config(|cfg| {
            cfg.record(&v.volume_guid, v.drive_letter, &v.label);
        })?;
        let AdminOpResult::MountToFolder(switched) = admin_one(AdminOp::MountToFolder {
            volume_guid,
            folder,
        })?
        else {
            return Err("폴더 마운트 응답을 확인할 수 없어요.".into());
        };
        state.update_config(|cfg| {
            cfg.record(&v.volume_guid, switched.previous_drive_letter, &v.label)
                .managed_mount_path = Some(switched.mount_folder.clone());
        })?;
        Ok(switched.mount_folder)
    })
    .await
}

fn restore(state: &AppState, v: &VolumeInfo, preferred: Option<char>) -> Result<char> {
    ensure_mount_switchable(state, v)?;
    let config = state.config();
    let prior = config.volume_record(&v.volume_guid);
    let root = prior
        .and_then(|r| r.managed_mount_path.as_deref())
        .and_then(Path::parent)
        .or_else(|| {
            v.mount_folders
                .first()
                .and_then(|folder| folder.parent())
                .filter(|parent| parent.parent().is_some())
        })
        .unwrap_or(&config.mount_root)
        .to_owned();
    let AdminOpResult::RestoreDriveLetter(letter) = admin_one(AdminOp::RestoreDriveLetter {
        volume_guid: v.volume_guid.clone(),
        preferred_letter: preferred.or_else(|| prior.and_then(|r| r.original_drive_letter)),
        managed_mount_root: root,
    })?
    else {
        return Err("드라이브 문자 복원 응답을 확인할 수 없어요.".into());
    };
    state.update_config(|cfg| {
        cfg.record(&v.volume_guid, v.drive_letter, &v.label)
            .managed_mount_path = None;
    })?;
    Ok(letter)
}

#[tauri::command]
pub async fn restore_volume_to_letter(
    app: AppHandle,
    volume_guid: String,
    preferred_letter: Option<char>,
) -> Result<char> {
    background(move || {
        let state = app.state::<AppState>();
        let _guard = state.begin_operation()?;
        restore(&state, &volume(&volume_guid)?, preferred_letter)
    })
    .await
}

#[derive(Deserialize)]
pub struct MemberInput {
    volume_guid: String,
    backup: bool,
    allow_data_loss: bool,
}

#[derive(Deserialize)]
pub struct FormatVolume {
    #[serde(flatten)]
    member: MemberInput,
    label: String,
    cluster_bytes: u32,
    job_id: String,
}

fn prepare_format(
    app: &AppHandle,
    job: &Job<'_>,
    v: &VolumeInfo,
    root: &Path,
    input: &MemberInput,
) -> Result<UserDataCounts> {
    fallible(v.ensure_formattable())?;
    job.check()?;
    let source = Path::new(&v.volume_guid);
    job.progress(app, "기존 데이터 검사", 0, 0, true);
    let report = fallible(inspect_existing_data(source))?;
    if !report.has_user_data || !input.backup && input.allow_data_loss {
        return Ok(report.user_data_counts());
    }
    if !input.backup {
        return Err("기존 데이터가 있어요. 백업하거나 데이터 삭제를 승인해 주세요.".into());
    }
    let mut last = Instant::now() - Duration::from_secs(1);
    let backup = fallible(backup_volume_data(
        source,
        &v.volume_guid,
        &v.label,
        root,
        &job.cancel,
        |p| {
            if last.elapsed() >= Duration::from_millis(150)
                || p.copied_bytes == p.total_bytes && p.copied_files == p.total_files
            {
                job.progress(
                    app,
                    &format!("{} 백업", v.label),
                    p.copied_bytes,
                    p.total_bytes,
                    true,
                );
                last = Instant::now();
            }
        },
    ))?;
    if backup.user_data_counts() != report.user_data_counts() {
        return Err("데이터가 검사 중 변경됐어요. 다시 확인해 주세요.".into());
    }
    Ok(backup.user_data_counts())
}

fn format_op(v: &VolumeInfo, label: String, cluster_bytes: u32, data: UserDataCounts) -> AdminOp {
    AdminOp::FormatExfat {
        volume_guid: v.volume_guid.clone(),
        label,
        cluster_bytes,
        expected_data: Some(data),
    }
}

#[tauri::command]
pub async fn format_volume_with_backup(app: AppHandle, req: FormatVolume) -> Result<()> {
    background(move || {
        let state = app.state::<AppState>();
        let job = state.job(req.job_id)?;
        let _guard = state.begin_operation()?;
        let v = volume(&req.member.volume_guid)?;
        fallible(validate_exfat_format(&req.label, req.cluster_bytes))?;
        let data = prepare_format(&app, &job, &v, &state.config().backup_root, &req.member)?;
        job.check()?;
        job.progress(&app, "관리자 승인 및 exFAT 포맷", 0, 0, false);
        match admin_one(format_op(&v, req.label, req.cluster_bytes, data))? {
            AdminOpResult::FormatExfat => Ok(()),
            _ => Err("포맷 응답을 확인할 수 없어요.".into()),
        }
    })
    .await
}

fn roots(p: &RegisteredPool) -> Result<Vec<PathBuf>> {
    fallible(usbpool_core::resolve_pool_members(&p.meta_dir, &[], &[]))
}

#[tauri::command]
pub async fn scan_pools(app: AppHandle) -> Result<Vec<Value>> {
    background(move || {
        let config = app.state::<AppState>().config();
        Ok(fallible(usbpool_core::scan_pools(&[]))?
            .into_iter()
            .map(|p| {
                json!({
                    "pool_id": p.pool_id, "name": p.pool_name, "meta_dir": p.meta_dir,
                    "found_count": p.found_members.len(), "missing_ids": p.missing_member_ids,
                    "metadata_available": p.expected_member_ids.is_some(),
                    "registered": config.pools.iter().any(|r| r.pool_id == p.pool_id),
                })
            })
            .collect())
    })
    .await
}

fn registration(m: &PoolManifest, mount_point: String, auto_mount: bool) -> RegisteredPool {
    RegisteredPool {
        pool_id: m.pool_id.clone(),
        name: m.pool_name.clone(),
        meta_dir: m.meta_dir.clone(),
        mount_point,
        auto_mount,
        cache_mode: m.cache_mode,
        compression: m.compression,
        destage_limit_mbps: m.destage_limit_mbps,
        auto_tier_enabled: m.auto_tier.enabled,
    }
}

#[tauri::command]
pub async fn register_scanned_pool(
    app: AppHandle,
    pool_id: String,
    drive_letter: char,
    auto_mount: bool,
) -> Result<RegisteredPool> {
    background(move || {
        let state = app.state::<AppState>();
        let _guard = state.begin_operation()?;
        let config = state.config();
        if config.pools.iter().any(|p| p.pool_id == pool_id) {
            return Err("이미 등록된 풀이에요.".into());
        }
        let mount_point = drive_point(&config, drive_letter)?;
        let scanned = fallible(usbpool_core::scan_pools(&[]))?
            .into_iter()
            .find(|p| p.pool_id == pool_id)
            .ok_or("스캔된 풀을 찾을 수 없어요.")?;
        let first = scanned
            .found_members
            .first()
            .ok_or("연결된 멤버를 찾을 수 없어요.")?;
        let manifest: PoolManifest = fallible(serde_json::from_reader(fallible(fs::File::open(
            first.root.join("pool.json"),
        ))?))?;
        if manifest.pool_id != pool_id {
            return Err("풀 정보가 스캔 이후에 변경됐어요.".into());
        }
        let pool = registration(&manifest, mount_point, auto_mount);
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
    })
    .await
}

fn offline(state: &AppState, id: &str) -> Result<RegisteredPool> {
    if state.mounts.lock().unwrap().contains_key(id) || state.draining.lock().unwrap().contains(id)
    {
        return Err("풀을 안전하게 언마운트한 뒤 다시 실행해 주세요.".into());
    }
    state.pool(id)
}

#[tauri::command]
pub async fn unregister_pool(app: AppHandle, pool_id: String) -> Result<()> {
    background(move || {
        let state = app.state::<AppState>();
        let _guard = state.begin_operation()?;
        offline(&state, &pool_id)?;
        state.update_config(|cfg| cfg.pools.retain(|p| p.pool_id != pool_id))?;
        changed(&app);
        Ok(())
    })
    .await
}

fn dos_path(path: &Path) -> PathBuf {
    let path = path.to_string_lossy();
    PathBuf::from(path.strip_prefix(r"\\?\").unwrap_or(&path))
}

fn protection_paths(cfg: &GuiConfig) -> Vec<PathBuf> {
    let mut paths = BTreeSet::from([cfg.mount_root.clone(), default_meta_root()]);
    paths.extend(cfg.pools.iter().map(|p| dos_path(&p.meta_dir)));
    paths.extend(cfg.volume_registry.values().filter_map(|r| {
        r.managed_mount_path
            .as_deref()
            .and_then(Path::parent)
            .map(Path::to_path_buf)
    }));
    paths.into_iter().collect()
}

#[tauri::command]
pub async fn inspect_protection(app: AppHandle) -> Result<ProtectionStatus> {
    background(move || {
        fallible(usbpool_win::protection::inspect_protection(
            &protection_paths(&app.state::<AppState>().config()),
        ))
    })
    .await
}

#[tauri::command]
pub async fn apply_protection(app: AppHandle) -> Result<ProtectionStatus> {
    background(move || {
        let state = app.state::<AppState>();
        let _guard = state.begin_operation()?;
        let backend_paths = protection_paths(&state.config());
        let results = admin(vec![
            AdminOp::ApplyProtection {
                backend_paths: backend_paths.clone(),
            },
            AdminOp::InspectProtection { backend_paths },
        ])?;
        match results.as_slice() {
            [AdminOpResult::ApplyProtection(_), AdminOpResult::InspectProtection(status)] => {
                Ok(status.clone())
            }
            [AdminOpResult::Error(error), _] | [_, AdminOpResult::Error(error)] => {
                Err(error.clone())
            }
            _ => Err("보호 상태를 확인할 수 없어요.".into()),
        }
    })
    .await
}

const CLUSTER_BYTES: u32 = 131_072;

struct NewMember {
    volume: VolumeInfo,
    folder: PathBuf,
    label: String,
    data: UserDataCounts,
}

fn member_batch(members: &[NewMember], backend_paths: Vec<PathBuf>) -> Vec<AdminOp> {
    let mut ops = Vec::with_capacity(members.len() * 2 + 1);
    for m in members {
        ops.push(format_op(&m.volume, m.label.clone(), CLUSTER_BYTES, m.data));
        ops.push(AdminOp::MountToFolder {
            volume_guid: m.volume.volume_guid.clone(),
            folder: m.folder.clone(),
        });
    }
    ops.push(AdminOp::ApplyProtection { backend_paths });
    ops
}

fn execute_members(
    app: &AppHandle,
    state: &AppState,
    job: &Job<'_>,
    members: &[NewMember],
    protection: Vec<PathBuf>,
) -> Result<Option<String>> {
    job.check()?;
    state.update_config(|cfg| {
        for m in members {
            let v = &m.volume;
            cfg.record(&v.volume_guid, v.drive_letter, &v.label);
        }
    })?;
    job.check()?;
    job.progress(app, "관리자 승인 · 포맷 · 폴더 마운트 · 보호", 0, 0, false);
    let results = admin(member_batch(members, protection))?;
    let (member_results, _) = results.as_chunks::<2>();
    // Persist every successful mount so later recovery can restore its letter.
    state.update_config(|cfg| {
        for (m, pair) in members.iter().zip(member_results) {
            if let AdminOpResult::MountToFolder(switched) = &pair[1] {
                cfg.record(
                    &m.volume.volume_guid,
                    switched.previous_drive_letter,
                    &m.label,
                )
                .managed_mount_path = Some(switched.mount_folder.clone());
            }
        }
    })?;
    for (m, pair) in members.iter().zip(member_results) {
        if !matches!(
            pair,
            [AdminOpResult::FormatExfat, AdminOpResult::MountToFolder(_)]
        ) {
            let errors = pair
                .iter()
                .filter_map(|r| match r {
                    AdminOpResult::Error(error) => Some(error.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join(" / ");
            return Err(format!(
                "배치가 일부 완료됐어요. {}의 결과와 백업을 확인해 주세요. {errors}",
                m.volume.volume_guid
            ));
        }
        if !volumes::mount_point_volume_guid(&m.folder)
            .is_ok_and(|guid| guid.eq_ignore_ascii_case(&m.volume.volume_guid))
        {
            return Err(format!(
                "폴더의 볼륨 연결이 바뀌었어요. {}",
                m.folder.display()
            ));
        }
    }
    Ok(match results.last() {
        Some(AdminOpResult::ApplyProtection(report)) => report.search_error.clone(),
        Some(AdminOpResult::Error(error)) => Some(error.clone()),
        _ => Some("보호 규칙 적용 결과를 확인할 수 없어요.".into()),
    })
}

fn validate_host_volumes(members: &[VolumeInfo], paths: &[&Path]) -> Result<()> {
    for path in paths {
        let existing = path
            .ancestors()
            .find(|p| p.exists())
            .ok_or("저장 경로의 볼륨을 찾을 수 없어요.")?;
        let canonical = dos_path(&fallible(fs::canonicalize(existing))?);
        let raw = dos_path(existing);
        for p in [&canonical, &raw] {
            let guid = p
                .ancestors()
                .find_map(|ancestor| volumes::mount_point_volume_guid(ancestor).ok())
                .ok_or("저장 경로의 볼륨을 찾을 수 없어요.")?;
            if members
                .iter()
                .any(|v| guid.eq_ignore_ascii_case(&v.volume_guid))
            {
                return Err(
                    "선택한 USB와 다른 볼륨에 마운트, 백업 및 메타데이터 경로를 지정해 주세요."
                        .into(),
                );
            }
        }
    }
    Ok(())
}

#[derive(Deserialize)]
pub struct CreatePool {
    job_id: String,
    members: Vec<MemberInput>,
    name: String,
    drive_letter: char,
    compression: CompressionCodec,
    cache_mode: CacheMode,
    reserve_percent: u8,
    destage_limit_mbps: u32,
    auto_tier_enabled: bool,
    auto_mount: bool,
    mount_now: bool,
}

#[tauri::command]
pub async fn create_pool_wizard(app: AppHandle, req: CreatePool) -> Result<Value> {
    background(move || {
        let state = app.state::<AppState>();
        let job = state.job(req.job_id)?;
        let _guard = state.begin_operation()?;
        let cfg = state.config();
        let name = folder_name(&req.name)?;
        if req.members.is_empty()
            || req.reserve_percent > 50
            || cfg.pools.iter().any(|p| p.name.eq_ignore_ascii_case(name))
        {
            return Err("멤버 선택, 풀 이름과 OP 비율(0–50%)을 확인해 주세요.".into());
        }
        let mount_point = drive_point(&cfg, req.drive_letter)?;
        let root = mount_root(&cfg.mount_root)?;
        let meta = default_meta_root();
        let selected: Vec<_> = req
            .members
            .iter()
            .map(|m| volume(&m.volume_guid))
            .collect::<Result<_>>()?;
        if selected
            .iter()
            .map(|v| v.volume_guid.to_ascii_lowercase())
            .collect::<BTreeSet<_>>()
            .len()
            != selected.len()
        {
            return Err("같은 볼륨을 두 번 선택했어요.".into());
        }
        validate_host_volumes(&selected, &[&root, &cfg.backup_root, &meta])?;
        let mut members = Vec::new();
        for (index, (v, input)) in selected.into_iter().zip(req.members).enumerate() {
            let folder = folder_target(&root, &format!("{name}_m{}", index + 1), &v)?;
            let data = prepare_format(&app, &job, &v, &cfg.backup_root, &input)?;
            members.push(NewMember {
                volume: v,
                folder,
                label: format!("WUP{}", index + 1),
                data,
            });
        }
        let mut warning = execute_members(&app, &state, &job, &members, vec![root, meta.clone()])?;
        job.progress(&app, "풀 메타데이터 초기화", 0, 0, false);
        let roots: Vec<_> = members.iter().map(|m| m.folder.join(".usbpool")).collect();
        let manifest = fallible(PoolEngine::init(
            &roots,
            PoolInitOptions {
                pool_name: name.to_owned(),
                meta_dir: Some(meta.join(Uuid::new_v4().to_string())),
                cache_mode: req.cache_mode,
                compression: req.compression,
                reserve_percent: req.reserve_percent,
                destage_limit_mbps: req.destage_limit_mbps,
                auto_tier: AutoTierConfig {
                    enabled: req.auto_tier_enabled,
                    ..AutoTierConfig::default()
                },
                ..PoolInitOptions::default()
            },
        ))?;
        let pool = registration(&manifest, mount_point, req.auto_mount);
        state.update_config(|cfg| {
            for (index, m) in members.iter().enumerate() {
                let record = cfg.record(&m.volume.volume_guid, m.volume.drive_letter, &m.label);
                record.last_pool_id = Some(pool.pool_id.clone());
                record.last_member_id = Some(index as u32);
            }
            cfg.pools.push(pool.clone());
        })?;
        if req.mount_now {
            if let Err(error) = mount_locked(&state, &pool.pool_id) {
                warning = Some(format!(
                    "{}마운트 실패: {error}",
                    warning.map_or(String::new(), |w| format!("{w} / "))
                ));
            }
        }
        changed(&app);
        Ok(json!({ "pool": pool, "warning": warning }))
    })
    .await
}

fn open(p: &RegisteredPool) -> Result<PoolEngine> {
    fallible(PoolEngine::open_with_options(
        &roots(p)?,
        PoolOpenOptions {
            meta_dir_override: Some(p.meta_dir.clone()),
            cache_mode_override: Some(p.cache_mode),
            auto_tier_enabled_override: Some(p.auto_tier_enabled),
            destage_limit_mbps_override: Some(p.destage_limit_mbps),
            ..PoolOpenOptions::default()
        },
    ))
}

fn mount_locked(state: &AppState, id: &str) -> Result<()> {
    if state.mounts.lock().unwrap().contains_key(id) {
        return Ok(());
    }
    let p = offline(state, id)?;
    let engine = Arc::new(open(&p)?);
    let host = fallible(MountedPool::mount(
        Arc::clone(&engine),
        MountOptions {
            mount_point: p.mount_point.clone(),
            volume_label: Some(p.name),
            debug: false,
        },
    ))?;
    state.mounts.lock().unwrap().insert(
        id.into(),
        ActiveMount {
            host,
            previous: engine.stats(),
            engine,
            mount_point: p.mount_point,
            sampled_at: Instant::now(),
            fault_reported: false,
        },
    );
    Ok(())
}

pub fn mount_registered(app: &AppHandle, id: &str) -> Result<()> {
    let state = app.state::<AppState>();
    let _guard = state.begin_operation()?;
    mount_locked(&state, id)?;
    changed(app);
    Ok(())
}

#[tauri::command]
pub async fn mount_pool(app: AppHandle, pool_id: String) -> Result<()> {
    background(move || mount_registered(&app, &pool_id)).await
}

pub fn unmount_registered(app: &AppHandle, id: &str, fast: bool) -> Result<()> {
    let state = app.state::<AppState>();
    let _guard = state.begin_operation()?;
    unmount_locked(app, &state, id, fast)
}

pub fn unmount_locked(app: &AppHandle, state: &AppState, id: &str, fast: bool) -> Result<()> {
    let job = if fast || state.exiting.load(Ordering::Acquire) {
        None
    } else {
        Some(state.job(format!("drain:{id}"))?)
    };
    let mount = state
        .mounts
        .lock()
        .unwrap()
        .remove(id)
        .ok_or("마운트된 풀을 찾을 수 없어요.")?;
    state.draining.lock().unwrap().insert(id.to_owned());
    changed(app);
    let engine = mount.host.detach_host();
    let total = engine.stats().pending_stage_bytes;
    let emit = |remaining, done, phase, cancellable| {
        let _ = app.emit("pool://drain-progress", json!({
            "pool_id": id, "total_bytes": total, "remaining_bytes": remaining, "done": done, "phase": phase,
            "job_id": job.as_ref().map(|job| &job.id), "cancellable": cancellable,
        }));
    };
    let interactive = job.is_some();
    let result = thread::scope(|scope| {
        let worker = scope.spawn(|| {
            if interactive {
                engine.drain_cache()
            } else {
                engine.shutdown_with_mode(!fast)
            }
        });
        while !worker.is_finished() {
            if job
                .as_ref()
                .is_some_and(|job| job.cancel.load(Ordering::Acquire))
            {
                emit(
                    engine.stats().pending_stage_bytes,
                    false,
                    "SSD에 저장 중",
                    false,
                );
                // Fast shutdown wakes drain_cache before acquiring the mutation lock.
                let close = fallible(engine.shutdown_with_mode(false));
                let drained = worker
                    .join()
                    .map_err(|_| "드레인 작업이 중단됐어요.".to_owned())?;
                if !matches!(&drained, Err(usbpool_core::PoolError::InvalidPoolState(message))
                    if message == "pool has been shut down")
                {
                    fallible(drained)?;
                }
                return close;
            }
            emit(
                engine.stats().pending_stage_bytes,
                false,
                if fast {
                    "SSD에 저장 중"
                } else {
                    "USB로 드레인 중"
                },
                interactive,
            );
            thread::sleep(Duration::from_millis(500));
        }
        let drained = worker
            .join()
            .map_err(|_| "종료 작업이 중단됐어요.".to_owned())
            .and_then(fallible);
        if interactive {
            emit(
                engine.stats().pending_stage_bytes,
                false,
                "마무리 중",
                false,
            );
            let close = fallible(engine.shutdown_with_mode(drained.is_ok()));
            drained.and(close)
        } else {
            drained
        }
    });
    state.draining.lock().unwrap().remove(id);
    emit(engine.stats().pending_stage_bytes, true, "종료", false);
    changed(app);
    result
}

#[tauri::command]
pub async fn unmount_pool(app: AppHandle, pool_id: String, fast_mode: bool) -> Result<()> {
    background(move || unmount_registered(&app, &pool_id, fast_mode)).await
}

#[tauri::command]
pub async fn get_pool_detail(app: AppHandle, pool_id: String) -> Result<Value> {
    background(move || {
        let state = app.state::<AppState>();
        let pool = state.pool(&pool_id)?;
        let engine = state
            .mounts
            .lock()
            .unwrap()
            .get(&pool_id)
            .map(|m| Arc::clone(&m.engine));
        let draining = state.draining.lock().unwrap().contains(&pool_id);
        let status = if draining {
            "draining"
        } else if engine.is_some() {
            "mounted"
        } else {
            "offline"
        };
        let mut detail = json!({ "pool": pool, "status": status, "space": null, "masking": null });
        if let Some(engine) = engine {
            detail["masking"] = json!(engine.manifest().payload_mask_key.is_some());
            match engine.volume_space() {
                Ok(space) => detail["space"] = json!(SpaceSnapshot::from(space)),
                Err(error) => detail["error"] = json!(error.to_string()),
            }
        } else if !draining {
            match roots(&pool)
                .and_then(|r| fallible(PoolEngine::inspect_with_meta(&r, Some(&pool.meta_dir))))
            {
                Ok(info) => {
                    detail["masking"] = json!(info.manifest.payload_mask_key.is_some());
                    detail["space"] = json!(SpaceSnapshot::from(usbpool_core::VolumeSpace {
                        effective_total_bytes: info.effective_total_bytes,
                        effective_free_bytes: info.effective_free_bytes,
                        reserved_total_bytes: info.reserved_usb_bytes,
                        members: info.members,
                    }));
                }
                Err(error) => detail["error"] = json!(error),
            }
        }
        Ok(detail)
    })
    .await
}

#[derive(Deserialize)]
pub struct AddMember {
    job_id: String,
    pool_id: String,
    member: MemberInput,
}

#[tauri::command]
pub async fn add_pool_member(app: AppHandle, req: AddMember) -> Result<Value> {
    background(move || {
        let state = app.state::<AppState>();
        let job = state.job(req.job_id)?;
        let _guard = state.begin_operation()?;
        let pool = offline(&state, &req.pool_id)?;
        let roots = roots(&pool)?;
        fallible(PoolEngine::inspect_with_meta(&roots, Some(&pool.meta_dir)))?;
        let cfg = state.config();
        let root = mount_root(&cfg.mount_root)?;
        let v = volume(&req.member.volume_guid)?;
        validate_host_volumes(
            std::slice::from_ref(&v),
            &[&root, &cfg.backup_root, &pool.meta_dir],
        )?;
        let suffix = Uuid::new_v4().simple().to_string();
        let prefix = folder_name(&pool.name)
            .ok()
            .filter(|s| s.encode_utf16().count() < 65)
            .unwrap_or("pool");
        let folder = folder_target(&root, &format!("{prefix}_m{}", &suffix[..8]), &v)?;
        let data = prepare_format(&app, &job, &v, &cfg.backup_root, &req.member)?;
        let m = NewMember {
            volume: v,
            folder,
            label: "WUPMEMBER".into(),
            data,
        };
        let warning = execute_members(
            &app,
            &state,
            &job,
            std::slice::from_ref(&m),
            vec![root, dos_path(&pool.meta_dir)],
        )?;
        let id = fallible(PoolEngine::add_member(
            &pool.meta_dir,
            &roots,
            &m.folder.join(".usbpool"),
            false,
        ))?;
        state.update_config(|cfg| {
            let r = cfg.record(&m.volume.volume_guid, m.volume.drive_letter, &m.label);
            r.last_pool_id = Some(req.pool_id);
            r.last_member_id = Some(id);
        })?;
        changed(&app);
        Ok(json!({ "member_id": id, "warning": warning }))
    })
    .await
}

#[derive(Deserialize)]
pub struct RemoveMember {
    job_id: String,
    pool_id: String,
    member_id: u32,
    restore_letter: bool,
}

fn transfer(app: &AppHandle, job: &Job<'_>, phase: &str, p: TransferProgress) {
    job.progress(app, phase, p.moved_bytes, p.total_bytes, true);
}

#[tauri::command]
pub async fn remove_pool_member(app: AppHandle, req: RemoveMember) -> Result<Value> {
    background(move || {
        let state = app.state::<AppState>();
        let job = state.job(req.job_id)?;
        let _guard = state.begin_operation()?;
        let pool = offline(&state, &req.pool_id)?;
        let roots = roots(&pool)?;
        let info = fallible(PoolEngine::inspect_with_meta(&roots, Some(&pool.meta_dir)))?;
        let m = info
            .members
            .iter()
            .find(|m| m.member_id == req.member_id)
            .ok_or("멤버를 찾을 수 없어요.")?;
        let container = m
            .root
            .file_name()
            .is_some_and(|name| name.eq_ignore_ascii_case(".usbpool"));
        let path = if container {
            m.root.parent().unwrap_or(&m.root)
        } else {
            &m.root
        };
        let guid = volumes::mount_point_volume_guid(path)
            .ok()
            .or_else(|| volumes::mount_point_volume_guid(&dos_path(path)).ok());
        if req.restore_letter && guid.is_none() {
            return Err(
                "이 멤버의 Windows 볼륨을 확인할 수 없어요. 문자 복원을 끄고 다시 실행해 주세요."
                    .into(),
            );
        }
        let report = fallible(usbpool_core::remove_member_cancellable(
            &pool.meta_dir,
            &roots,
            MemberTarget::Id(req.member_id),
            &job.cancel,
            |p| transfer(&app, &job, "멤버 데이터 대피", p),
        ))?;
        let finish = || -> Result<Option<char>> {
            let Some(guid) = guid else {
                return Ok(None);
            };
            let v = volume(&guid)?;
            if v.pool_membership.is_some() {
                return Err("볼륨에 풀 멤버십이 남아 있어요.".into());
            }
            if container {
                match fs::remove_dir(Path::new(&guid).join(".usbpool")) {
                    Ok(()) => {}
                    Err(err)
                        if matches!(
                            err.kind(),
                            std::io::ErrorKind::NotFound | std::io::ErrorKind::DirectoryNotEmpty
                        ) => {}
                    Err(err) => return Err(err.to_string()),
                }
            }
            state.update_config(|cfg| {
                let r = cfg.record(&guid, v.drive_letter, &v.label);
                r.last_pool_id = None;
                r.last_member_id = None;
            })?;
            if req.restore_letter {
                job.progress(&app, "드라이브 문자 복원", 0, 0, false);
                return restore(&state, &v, None).map(Some);
            }
            Ok(None)
        };
        let (letter, warning) = match finish() {
            Ok(letter) => (letter, None),
            Err(err) => (
                None,
                Some(format!("멤버 대피는 완료했어요. 볼륨 정리 오류: {err}")),
            ),
        };
        changed(&app);
        Ok(json!({ "moved_bytes": report.moved_bytes, "letter": letter, "warning": warning }))
    })
    .await
}

#[tauri::command]
pub async fn rebalance_pool(app: AppHandle, pool_id: String, job_id: String) -> Result<Value> {
    background(move || {
        let state = app.state::<AppState>();
        let job = state.job(job_id)?;
        let _guard = state.begin_operation()?;
        let pool = offline(&state, &pool_id)?;
        let r = fallible(usbpool_core::rebalance_cancellable(
            &pool.meta_dir,
            &roots(&pool)?,
            &job.cancel,
            |p| transfer(&app, &job, "멤버 간 데이터 재배치", p),
        ))?;
        Ok(json!({ "moved_bytes": r.moved_bytes, "compacted_shards": r.compacted_shards }))
    })
    .await
}

fn verify_files(engine: &PoolEngine, app: &AppHandle, job: &Job<'_>) -> Result<Value> {
    let mut dirs = VecDeque::from([fallible(engine.stat_path("/"))?.id]);
    let mut buffer = vec![0; 1024 * 1024];
    let (mut files, mut bytes) = (0_u64, 0_u64);
    let mut last = Instant::now();
    while let Some(id) = dirs.pop_front() {
        job.check()?;
        for entry in fallible(engine.list_dir_by_id(id))? {
            job.check()?;
            if entry.kind == NodeKind::Directory {
                dirs.push_back(entry.id);
                continue;
            }
            let mut offset = 0;
            while offset < entry.size {
                job.check()?;
                let read = fallible(engine.read_at(entry.id, offset, &mut buffer))? as u64;
                if read == 0 {
                    return Err(format!(
                        "파일을 끝까지 읽을 수 없어요. {} (ID {})",
                        entry.name, entry.id
                    ));
                }
                offset += read;
                bytes += read;
                if last.elapsed() >= Duration::from_millis(200) {
                    job.progress(app, "파일과 메타데이터 읽기 검사", bytes, 0, true);
                    last = Instant::now();
                }
            }
            files += 1;
        }
    }
    Ok(json!({ "files": files, "bytes": bytes }))
}

#[tauri::command]
pub async fn verify_pool(app: AppHandle, pool_id: String, job_id: String) -> Result<Value> {
    background(move || {
        let state = app.state::<AppState>();
        let job = state.job(job_id)?;
        let _guard = state.begin_operation()?;
        let pool = offline(&state, &pool_id)?;
        job.progress(&app, "풀 구조 검사", 0, 0, true);
        job.check()?;
        let engine = open(&pool)?;
        let result = verify_files(&engine, &app, &job);
        let close = fallible(engine.shutdown_with_mode(false));
        result.and_then(|value| close.map(|()| value))
    })
    .await
}

#[tauri::command]
pub fn cancel_job(state: State<'_, AppState>, job_id: String) -> Result<()> {
    state.cancel(&job_id)
}

#[tauri::command]
pub fn exit_app(app: AppHandle) {
    tray::request_exit(&app);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn member_batch_formats_mounts_and_protects() {
        let volume = serde_json::from_value(json!({
            "volume_guid": "test-guid", "mount_folders": [], "access_paths": [], "label": "USB",
            "filesystem": "NTFS", "drive_type": "Removable", "bus_type": "Usb", "product_name": "",
            "total_bytes": 100, "free_bytes": 90, "has_media": true, "is_system_protected": false
        }))
        .unwrap();
        let member = NewMember {
            volume,
            folder: "member".into(),
            label: "WUP1".into(),
            data: UserDataCounts {
                files: 1,
                dirs: 2,
                bytes: 3,
            },
        };
        let ops = member_batch(&[member], vec!["mounts".into(), "pools".into()]);
        assert!(matches!(&ops[..], [
            AdminOp::FormatExfat { volume_guid, expected_data: Some(UserDataCounts { bytes: 3, .. }), .. },
            AdminOp::MountToFolder { folder, .. },
            AdminOp::ApplyProtection { backend_paths }
        ] if volume_guid == "test-guid" && folder == Path::new("member") && backend_paths.len() == 2));
    }

    #[test]
    fn rejects_windows_device_names_and_path_traversal() {
        for name in ["..", "COM1.log", "lpt²", "a/b", "x:", "x."] {
            assert!(folder_name(name).is_err(), "{name}");
        }
        assert_eq!(folder_name("Work Pool").unwrap(), "Work Pool");
    }
}
