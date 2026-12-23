use crate::{
    clock::format_ymd, clock::local_datetime, diagnostics, i18n::is_ko, i18n::t, log::log,
    log::Level, tray, Result,
};
use std::borrow::Cow;
use tauri::{AppHandle, Emitter};
pub(super) mod config;
mod errors;
pub(super) mod maintenance;
pub(super) mod mount;
pub(super) mod pools;
pub(super) mod protection;
pub(super) mod verify;
pub(super) mod volume_ops;
pub(super) mod volumes;

pub(crate) use config::explorer;
pub(crate) use errors::{generic_pool_fault, pool_fault_message, with_pool_members};
pub(crate) use mount::{
    mount_registered, try_auto_mount_registered, unmount_all_locked, unmount_all_registered,
    unmount_locked, unmount_registered,
};

#[cfg(test)]
mod tests;

async fn background<T: Send + 'static>(
    command: &str,
    task: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    let result = match tauri::async_runtime::spawn_blocking(task).await {
        Ok(result) => result,
        Err(tauri::Error::JoinError(error)) if error.is_panic() => {
            let payload = error.into_panic();
            let message = diagnostics::panic_message(&*payload);
            Err(if is_ko() {
                format!("작업이 예기치 않게 중단됐어요. {message}")
            } else {
                format!("Task stopped unexpectedly. {message}")
            })
        }
        Err(tauri::Error::JoinError(error)) if error.is_cancelled() => {
            Err(t("백그라운드 작업이 취소됐어요.", "Background task canceled.").into_owned())
        }
        Err(error) => Err(error.to_string()),
    };
    diagnostics::command(command, result)
}

async fn background_logged<T: Send + 'static>(
    app: AppHandle,
    command: &str,
    [start, success, failure]: [Cow<'_, str>; 3],
    task: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    diagnostics::log(command, format_args!("{start}"));
    log(&app, Level::Info, start);
    let result = background(command, task).await;
    if result.is_ok() {
        diagnostics::log(command, format_args!("{success}"));
    }
    log_result(&app, &result, success, failure);
    result
}

fn log_result<T>(
    app: &AppHandle,
    result: &Result<T>,
    success: Cow<'_, str>,
    failure: Cow<'_, str>,
) {
    match result {
        Ok(_) => log(app, Level::Info, success),
        Err(error) if is_canceled_error(error) => log(app, Level::Canceled, error),
        Err(error) => log(app, Level::Error, format!("{failure}: {error}")),
    }
}

fn is_canceled_error(error: &str) -> bool {
    matches!(
        error,
        "operation cancelled"
            | "UAC elevation was cancelled"
            | "Job canceled."
            | "작업을 취소했어요."
            | "Background task canceled."
            | "백그라운드 작업이 취소됐어요."
    )
}

fn member_error(label: &str, error: String) -> String {
    if is_canceled_error(&error) {
        error
    } else {
        format!("{label} · {error}")
    }
}

fn changed(app: &AppHandle) {
    let _ = app.emit("pool://changed", ());
    queue_tray_refresh(app);
}

pub(crate) fn queue_tray_refresh(app: &AppHandle) {
    // An OS shutdown on the main thread can wait for the operation lock.
    let handle = app.clone();
    let _ = app.run_on_main_thread(move || {
        if let Err(error) = tray::refresh_tray_menu(&handle) {
            tray::notify_error(&handle, error.to_string());
        }
    });
}

const VALID_UNTIL: &str = env!("WINUSBPOOL_VALID_UNTIL");

fn local_today_ymd() -> String {
    let (year, month, day, ..) = local_datetime();
    format_ymd(year, month, day)
}

fn is_expired_on(today_ymd: &str, valid_until_ymd: &str) -> bool {
    today_ymd > valid_until_ymd
}

pub(crate) fn is_usage_expired() -> bool {
    is_expired_on(&local_today_ymd(), VALID_UNTIL)
}

fn require_unexpired() -> Result<()> {
    if is_usage_expired() {
        return Err(t(
            &format!("사용 기한({VALID_UNTIL})이 종료되었습니다. 업데이트 버튼을 눌러 새 버전을 확인해 주세요."),
            &format!("The usage period ({VALID_UNTIL}) has expired. Click Updates to check for a new version."),
        )
        .into_owned());
    }
    Ok(())
}
