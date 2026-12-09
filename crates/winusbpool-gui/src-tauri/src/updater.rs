use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Mutex,
    },
    time::Duration,
};

use serde::Serialize;
use tauri::{AppHandle, Emitter, Manager};
use tauri_plugin_updater::{Error, Update, UpdaterExt};

use crate::{
    commands, fallible,
    i18n::t,
    state::{self, AppState, RecoverLock},
    Result,
};

#[derive(Default)]
pub struct UpdaterState {
    pending: Mutex<Option<Update>>,
    check_generation: AtomicU64,
    in_progress: AtomicBool,
}

struct InstallGuard<'a>(&'a AtomicBool);

impl<'a> InstallGuard<'a> {
    fn acquire(flag: &'a AtomicBool) -> Result<Self> {
        flag.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| Self(flag))
            .map_err(|_| busy_message())
    }
}

impl Drop for InstallGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[derive(Serialize)]
pub struct UpdateCheckResult {
    available: bool,
    current_version: String,
    version: Option<String>,
    date: Option<String>,
    notes: Option<String>,
    mounted_pool_count: usize,
}

#[derive(Clone, Copy, Serialize)]
struct UpdateProgressEvent {
    phase: &'static str,
    downloaded_bytes: u64,
    total_bytes: Option<u64>,
}

impl UpdateProgressEvent {
    fn emit(self, app: &AppHandle) {
        let _ = app.emit("app://update-progress", self);
    }
}

fn busy_message() -> String {
    t(
        "업데이트 설치가 이미 진행 중이에요.",
        "An update installation is already in progress.",
    )
    .into_owned()
}

fn update_error(error: Error, fallback: &str) -> String {
    match error {
        // The plugin groups all unsuccessful manifest HTTP responses into this variant.
        Error::ReleaseNotFound => t(
            "업데이트 파일을 찾을 수 없어요. 잠시 후 다시 시도해 주세요.",
            "The update file could not be found. Please try again later.",
        ),
        Error::Reqwest(ref error) if error.is_decode() => t(
            "GitHub의 업데이트 정보 형식이 올바르지 않아요.",
            "GitHub returned invalid update information.",
        ),
        Error::Serialization(_) | Error::Semver(_) | Error::UrlParse(_) => t(
            "GitHub의 업데이트 정보 형식이 올바르지 않아요.",
            "GitHub returned invalid update information.",
        ),
        Error::Reqwest(_) | Error::Network(_) => t(
            "GitHub에서 업데이트를 가져오지 못했어요. 인터넷 연결을 확인하고 다시 시도해 주세요.",
            "Could not retrieve the update from GitHub. Check your internet connection and try again.",
        ),
        Error::TargetNotFound(_) | Error::TargetsNotFound(_) => t(
            "이 Windows 버전에 맞는 업데이트 설치 파일을 찾을 수 없어요.",
            "The release has no installer for this Windows architecture.",
        ),
        Error::Minisign(_)
        | Error::Base64(_)
        | Error::SignatureUtf8(_)
        | Error::SignedVersionMismatch { .. }
        | Error::MissingSignedVersion => t(
            "업데이트 파일의 서명을 확인하지 못했어요. 공식 릴리스가 다시 게시된 뒤 시도해 주세요.",
            "The update signature could not be verified. Try again after the official release is republished.",
        ),
        _ => return format!("{fallback} {error}"),
    }
    .into_owned()
}

fn resolve_check_outcome<T>(outcome: std::result::Result<Option<T>, Error>) -> Result<Option<T>> {
    match outcome {
        Ok(update) => Ok(update),
        // When no release manifest is published yet (e.g. 404 on latest.json),
        // treat the current build as up-to-date rather than surfacing a setup error.
        Err(Error::ReleaseNotFound) => Ok(None),
        Err(error) => Err(update_error(
            error,
            &t(
                "업데이트를 확인하지 못했어요.",
                "Could not check for updates.",
            ),
        )),
    }
}

async fn find_update_raw(app: &AppHandle) -> std::result::Result<Option<Update>, Error> {
    app.updater_builder()
        .timeout(Duration::from_secs(120))
        // The default hook hides the window and clears its resources before ShellExecuteW
        // reports whether the installer could be launched.
        .on_before_exit(|| {})
        .build()?
        .check()
        .await
}

async fn find_update(app: &AppHandle) -> Result<Option<Update>> {
    let message = t(
        "업데이트를 확인하지 못했어요.",
        "Could not check for updates.",
    );
    find_update_raw(app)
        .await
        .map_err(|error| update_error(error, &message))
}

pub fn is_installing(app: &AppHandle) -> bool {
    app.state::<UpdaterState>()
        .in_progress
        .load(Ordering::Acquire)
}

#[tauri::command]
pub async fn check_for_updates(app: AppHandle) -> Result<UpdateCheckResult> {
    let updater = app.state::<UpdaterState>();
    let generation = {
        let mut pending = updater.pending.lock_recover();
        if is_installing(&app) {
            return Err(busy_message());
        }
        *pending = None;
        updater.check_generation.fetch_add(1, Ordering::Relaxed) + 1
    };
    let update = resolve_check_outcome(find_update_raw(&app).await)?;
    let result = UpdateCheckResult {
        available: update.is_some(),
        current_version: app.package_info().version.to_string(),
        version: update.as_ref().map(|update| update.version.clone()),
        date: update
            .as_ref()
            .and_then(|update| update.raw_json["pub_date"].as_str())
            .map(str::to_owned),
        notes: update.as_ref().and_then(|update| update.body.clone()),
        mounted_pool_count: app.state::<AppState>().mounts.lock_recover().len(),
    };
    let mut pending = updater.pending.lock_recover();
    if is_installing(&app) {
        return Err(busy_message());
    }
    if updater.check_generation.load(Ordering::Relaxed) == generation {
        *pending = update;
    }
    Ok(result)
}

#[tauri::command]
pub async fn install_update(app: AppHandle) -> Result<()> {
    let updater = app.state::<UpdaterState>();
    let _install = InstallGuard::acquire(&updater.in_progress)?;
    let pending = {
        let mut pending = updater.pending.lock_recover();
        updater.check_generation.fetch_add(1, Ordering::Relaxed);
        pending.take()
    };
    let update = match pending {
        Some(update) => update,
        None => find_update(&app).await?.ok_or_else(|| {
            t(
                "설치할 새 버전이 없어요.",
                "There is no newer version to install.",
            )
            .into_owned()
        })?,
    };
    drop(app.state::<AppState>().begin_operation()?);

    let progress = Mutex::new(UpdateProgressEvent {
        phase: "downloading",
        downloaded_bytes: 0,
        total_bytes: None,
    });
    progress.lock_recover().emit(&app);
    let bytes = update
        .download(
            |len, total| {
                let mut progress = progress.lock_recover();
                progress.downloaded_bytes += len as u64;
                progress.total_bytes = total;
                progress.emit(&app);
            },
            || {
                let mut progress = progress.lock_recover();
                progress.phase = "verifying";
                progress.emit(&app);
            },
        )
        .await
        .map_err(|error| {
            update_error(
                error,
                &t(
                    "업데이트를 받지 못했어요.",
                    "Could not download the update.",
                ),
            )
        })?;
    let progress = *progress.lock_recover();
    let app = app.clone();
    fallible(
        tauri::async_runtime::spawn_blocking(move || {
            install_downloaded(&app, update, &bytes, progress)
        })
        .await,
    )?
}

fn install_downloaded(
    app: &AppHandle,
    update: Update,
    bytes: &[u8],
    mut progress: UpdateProgressEvent,
) -> Result<()> {
    let state = app.state::<AppState>();
    let operation = state.begin_operation()?;
    progress.phase = "unmounting";
    progress.emit(app);
    let errors =
        commands::unmount_all_locked(&state, |id| commands::unmount_locked(app, &state, id, true));
    if !errors.is_empty() {
        return Err(format!(
            "{} {}",
            t(
                "풀을 안전하게 언마운트하지 못했어요.",
                "Could not safely unmount the pools."
            ),
            errors.join(" / "),
        ));
    }
    // A tray quit can claim shutdown even while the storage operation is locked.
    if state.exiting.swap(true, Ordering::AcqRel) {
        return state.ensure_not_exiting();
    }
    drop(operation);
    let watcher = state.watcher.lock_recover().take();
    drop(watcher);

    progress.phase = "installing";
    progress.emit(app);
    match update.install(bytes) {
        Ok(()) => {
            state.exit_ready.store(true, Ordering::Release);
            app.exit(0);
        }
        Err(error) => {
            let monitoring = state::start_hotplug_watcher(app);
            state.exiting.store(false, Ordering::Release);
            let mut message = update_error(
                error,
                &t(
                    "업데이트 설치를 시작하지 못했어요.",
                    "Could not start the update installer.",
                ),
            );
            if let Err(error) = monitoring {
                message.push_str(&format!(
                    " {} {error}",
                    t(
                        "USB 모니터링을 다시 시작하지 못했어요.",
                        "Could not restart USB monitoring.",
                    )
                ));
            }
            return Err(message);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{busy_message, resolve_check_outcome, update_error, InstallGuard};
    use std::sync::atomic::{AtomicBool, Ordering};
    use tauri_plugin_updater::Error;

    fn assert_localized(actual: &str, korean: &str, english: &str) {
        assert!(
            actual == korean || actual == english,
            "expected either localized message, got: {actual}"
        );
    }

    #[test]
    fn install_guard_excludes_a_second_install_and_releases_on_drop() {
        // Contract: only one update installation may hold the guard at a time, and dropping the
        // active guard must make a later installation possible. This protects updater state from
        // concurrent install commands.
        let installing = AtomicBool::new(false);
        let guard = InstallGuard::acquire(&installing).expect("first install should acquire guard");
        assert!(installing.load(Ordering::Acquire));

        let error = InstallGuard::acquire(&installing)
            .err()
            .expect("second install must be rejected");
        assert_localized(
            &error,
            "업데이트 설치가 이미 진행 중이에요.",
            "An update installation is already in progress.",
        );
        assert!(installing.load(Ordering::Acquire));

        drop(guard);
        assert!(!installing.load(Ordering::Acquire));
    }

    #[test]
    fn install_busy_message_uses_the_localized_guard_text() {
        // Contract: callers receive the same localized busy explanation when installation is
        // already active, so the command can safely report the rejected operation to the UI.
        assert_localized(
            &busy_message(),
            "업데이트 설치가 이미 진행 중이에요.",
            "An update installation is already in progress.",
        );
    }

    #[test]
    fn release_not_found_error_is_classified_as_missing_update_file() {
        // Contract: when ReleaseNotFound surfaces outside update checks (such as during install),
        // tell the user the update file was not found rather than exposing repository details.
        assert_localized(
            &update_error(Error::ReleaseNotFound, "fallback"),
            "업데이트 파일을 찾을 수 없어요. 잠시 후 다시 시도해 주세요.",
            "The update file could not be found. Please try again later.",
        );
    }

    #[test]
    fn release_not_found_during_check_is_treated_as_up_to_date() {
        // Contract: if no update manifest is published yet, checking for updates reports no
        // available update instead of displaying a failure alert.
        let outcome: std::result::Result<Option<()>, Error> = Err(Error::ReleaseNotFound);
        assert!(matches!(resolve_check_outcome(outcome), Ok(None)));
    }

    #[test]
    fn malformed_manifest_error_is_classified_as_invalid_update_information() {
        // Contract: malformed manifest serialization must be explained as invalid update metadata,
        // matching the plugin error category users can resolve by correcting the published JSON.
        let source =
            serde_json::from_str::<serde_json::Value>("{").expect_err("input is invalid JSON");
        assert_localized(
            &update_error(Error::Serialization(source), "fallback"),
            "GitHub의 업데이트 정보 형식이 올바르지 않아요.",
            "GitHub returned invalid update information.",
        );
    }

    #[test]
    fn download_network_error_is_classified_as_connectivity_problem() {
        // Contract: updater network failures must direct users to check connectivity and retry,
        // keeping transport errors distinct from invalid metadata or installer selection.
        assert_localized(
            &update_error(Error::Network("connection reset".into()), "fallback"),
            "GitHub에서 업데이트를 가져오지 못했어요. 인터넷 연결을 확인하고 다시 시도해 주세요.",
            "Could not retrieve the update from GitHub. Check your internet connection and try again.",
        );
    }

    #[test]
    fn missing_platform_error_is_classified_as_no_compatible_installer() {
        // Contract: a release without the current Windows target artifact must report installer
        // availability, so the user can distinguish a packaging gap from a download failure.
        assert_localized(
            &update_error(
                Error::TargetNotFound("x86_64-pc-windows-msvc".into()),
                "fallback",
            ),
            "이 Windows 버전에 맞는 업데이트 설치 파일을 찾을 수 없어요.",
            "The release has no installer for this Windows architecture.",
        );
    }

    #[test]
    fn unsigned_version_error_is_classified_as_signature_verification_failure() {
        // Contract: a missing required signed version must use the signature-verification guidance,
        // preserving the updater's trust boundary and asking for a correctly signed release.
        assert_localized(
            &update_error(Error::MissingSignedVersion, "fallback"),
            "업데이트 파일의 서명을 확인하지 못했어요. 공식 릴리스가 다시 게시된 뒤 시도해 주세요.",
            "The update signature could not be verified. Try again after the official release is republished.",
        );
    }

    #[test]
    fn unclassified_plugin_error_keeps_the_caller_fallback_and_plugin_detail() {
        // Contract: errors without a user-facing classification must retain both the caller's
        // operation-specific fallback and the plugin detail for diagnosis.
        assert_eq!(
            update_error(Error::EmptyEndpoints, "Could not check for updates."),
            "Could not check for updates. Updater does not have any endpoints set."
        );
    }
}
