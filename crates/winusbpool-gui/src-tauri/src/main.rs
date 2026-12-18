#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

#[cfg(test)]
#[path = "../build_date.rs"]
mod build_date;
mod autoplay;
mod benchmark;
mod clock;
mod commands;
mod config;
mod diagnostics;
mod i18n;
mod log;
mod mount_stderr;
mod state;
mod tray;
mod updater;

use std::{
    ffi::{OsStr, OsString},
    path::PathBuf,
    sync::{atomic::Ordering, mpsc},
    thread,
};

use tauri::{Emitter, Manager, RunEvent, WindowEvent};
use usbpool_win::admin::{admin_request_timeout, ADMIN_HELPER_TIMEOUT_EXIT_CODE};

use crate::{
    i18n::{resolved_language, set_language, t},
    log::{log, Level},
};

type Result<T> = std::result::Result<T, String>;

#[derive(Debug, PartialEq, Eq)]
enum ExternalAction {
    DumpIoFlight,
    SafeExit,
}

fn parse_external_action<S: AsRef<OsStr>>(args: &[S]) -> Option<ExternalAction> {
    args.iter().find_map(|arg| match arg.as_ref().to_str() {
        Some("--dump-io-flight" | "--dump-flight") => Some(ExternalAction::DumpIoFlight),
        Some("--safe-exit" | "--graceful-exit") => Some(ExternalAction::SafeExit),
        _ => None,
    })
}

#[cfg(test)]
mod external_action_tests {
    use super::*;

    #[test]
    fn parses_external_actions() {
        for flag in ["--dump-io-flight", "--dump-flight"] {
            assert_eq!(parse_external_action(&["winusbpool.exe", flag]), Some(ExternalAction::DumpIoFlight));
        }
        for flag in ["--safe-exit", "--graceful-exit"] {
            assert_eq!(parse_external_action(&[flag]), Some(ExternalAction::SafeExit));
        }
        assert_eq!(parse_external_action(&["winusbpool.exe", "--minimized", "other"]), None);
    }
}

fn fallible<T>(result: std::result::Result<T, impl std::fmt::Display>) -> Result<T> {
    result.map_err(|error| error.to_string())
}

fn helper_paths(args: &[OsString]) -> Result<(PathBuf, PathBuf, Option<PathBuf>)> {
    let arg = |name| {
        args.windows(2)
            .find(|pair| pair[0] == name)
            .filter(|pair| !pair[1].is_empty() && !pair[1].to_string_lossy().starts_with("--"))
            .map(|pair| PathBuf::from(&pair[1]))
            .ok_or_else(|| format!("Missing {name} path"))
    };
    let progress = args
        .iter()
        .any(|value| value == "--progress")
        .then(|| arg("--progress"))
        .transpose()?;
    Ok((arg("--request")?, arg("--response")?, progress))
}

fn main() -> std::process::ExitCode {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.iter().any(|arg| arg == "__admin-helper") {
        return match helper_paths(&args).and_then(|(request, response, progress)| {
            // This process only serves the elevated request. The GUI runs in the caller.
            let (finished, wait) = mpsc::channel::<()>();
            let timeout = admin_request_timeout(&request);
            let watchdog = thread::spawn(move || {
                if wait.recv_timeout(timeout) == Err(mpsc::RecvTimeoutError::Timeout) {
                    std::process::exit(ADMIN_HELPER_TIMEOUT_EXIT_CODE as i32);
                }
            });
            let result = fallible(usbpool_win::admin::execute_admin_helper_with_progress(
                &request, &response, progress.as_deref(),
            ));
            drop(finished);
            let _ = watchdog.join();
            result
        }) {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("{error}");
                std::process::ExitCode::FAILURE
            }
        };
    }

    diagnostics::install_panic_hook();
    let minimized = args.iter().any(|arg| arg == "--minimized");
    let external_action = parse_external_action(&args);
    let result = tauri::Builder::default()
        .plugin(tauri_plugin_single_instance::init(|app, args, _cwd| {
            match parse_external_action(&args) {
                Some(ExternalAction::DumpIoFlight) => state::request_io_flight_dump(app),
                Some(ExternalAction::SafeExit) => {
                    diagnostics::log("external_control", format_args!("safe-exit requested"));
                    tray::request_exit(app);
                }
                None if !args.iter().any(|arg| arg == "--minimized") => tray::show_window(app),
                None => {}
            }
        }))
        .plugin(tauri_plugin_updater::Builder::new().build())
        .setup(move |app| {
            if let Some(action) = external_action {
                diagnostics::log("external_control", format_args!("ignored {:?}: no running instance", action));
                app.handle().exit(0);
                return Ok(());
            }
            let state = state::AppState::load().map_err(std::io::Error::other)?;
            set_language(resolved_language(&state.config().language));
            app.manage(state);
            app.manage(updater::UpdaterState::default());
            if let Some(window) = app.get_webview_window("main") {
                if let Ok(hwnd) = window.hwnd() {
                    let hwnd = windows::Win32::Foundation::HWND(hwnd.0 as *mut std::ffi::c_void);
                    if let Err(error) = app.state::<state::AppState>().autoplay.attach_window(hwnd)
                    {
                        diagnostics::log(
                            "autoplay",
                            format_args!("window subclass install failed: {error}"),
                        );
                    }
                }
            }
            log(
                app.handle(),
                Level::Info,
                t("WinUsbPool을 시작했어요.", "WinUsbPool started."),
            );
            tray::install(app.handle())?;
            if let Err(error) = state::start_monitoring(app.handle()) {
                tray::notify_error(app.handle(), error);
            }
            if !minimized {
                tray::show_window(app.handle());
            }
            let app = app.handle().clone();
            tauri::async_runtime::spawn_blocking(move || {
                commands::try_auto_mount_registered(&app);
            });
            Ok(())
        })
        .on_window_event(|window, event| {
            if let WindowEvent::CloseRequested { api, .. } = event {
                api.prevent_close();
                let app = window.app_handle();
                if updater::is_installing(app) {
                    return;
                }
                if commands::is_usage_expired() {
                    tray::request_exit(app);
                    return;
                }
                match app
                    .state::<state::AppState>()
                    .config()
                    .close_action
                    .as_str()
                {
                    "tray" => {
                        if let Err(error) = tray::hide_window(app) {
                            tray::notify_error(app, error);
                        }
                    }
                    "exit" => tray::request_exit(app),
                    _ => {
                        log(
                            app,
                            Level::Info,
                            t("닫기 동작을 물어봤어요.", "Close choice requested."),
                        );
                        let _ = app.emit("app://close-requested", ());
                    }
                }
            }
        })
        .invoke_handler(tauri::generate_handler![
            commands::get_config,
            commands::get_app_info,
            updater::check_for_updates,
            updater::install_update,
            commands::save_config,
            commands::set_hub_external_power,
            commands::set_volume_hub_override,
            commands::set_volume_hub_overrides,
            commands::update_pool_cache,
            commands::validate_mount_root,
            commands::get_available_drive_letters,
            commands::open_in_explorer,
            commands::list_volumes,
            commands::benchmark_volumes,
            commands::cancel_volume_benchmark,
            commands::list_volume_benchmarks,
            commands::reset_volume_assignment,
            commands::inspect_volume_data,
            commands::cleanup_orphan_usbpool_dir,
            commands::inspect_disk_data,
            commands::switch_volume_to_folder,
            commands::restore_volume_to_letter,
            commands::format_volume_with_backup,
            commands::merge_disk_to_single_exfat,
            commands::clear_exfat_data,
            commands::scan_pools,
            commands::delete_unregistered_pool_storage,
            commands::register_scanned_pool,
            commands::unregister_pool,
            commands::format_pool,
            commands::create_pool_wizard,
            commands::mount_pool,
            commands::unmount_pool,
            commands::unmount_all_pools,
            commands::get_pool_detail,
            commands::rebuild_pool_metadata,
            commands::add_pool_member,
            commands::remove_pool_member,
            commands::rebalance_pool,
            commands::v5_maintenance_participants,
            commands::resume_pool_maintenance,
            commands::verify_pool,
            commands::cancel_job,
            commands::inspect_protection,
            commands::apply_protection,
            commands::repair_dirty_volumes,
            commands::get_logs,
            commands::clear_logs,
            commands::close_choice,
            commands::exit_app,
        ])
        .build(tauri::generate_context!());
    match result {
        Ok(app) => {
            app.run(|app, event| {
                let exit_ready = || {
                    app.try_state::<state::AppState>()
                        .map_or(true, |state| state.exit_ready.load(Ordering::Acquire))
                };
                match event {
                    RunEvent::ExitRequested { api, .. } if !exit_ready() => {
                        api.prevent_exit();
                        tray::request_exit(app);
                    }
                    // On Windows, Tao can exit directly on WM_ENDSESSION.
                    RunEvent::Exit if !exit_ready() => tray::finish_fast_shutdown(app),
                    _ => {}
                }
            });
            std::process::ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}");
            std::process::ExitCode::FAILURE
        }
    }
}
