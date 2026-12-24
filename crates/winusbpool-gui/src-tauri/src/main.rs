#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod autoplay;
mod benchmark;
#[cfg(test)]
#[path = "../build_date.rs"]
mod build_date;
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

#[derive(Debug, Default, PartialEq, Eq)]
struct LaunchOptions {
    start_in_tray: bool,
    no_auto_mount: bool,
    external_action: Option<ExternalAction>,
}

impl LaunchOptions {
    fn parse<S: AsRef<OsStr>>(args: &[S]) -> Self {
        let mut options = Self::default();
        for arg in args {
            match arg.as_ref().to_str() {
                Some("--tray" | "--minimized" | "--background" | "--hidden") => {
                    options.start_in_tray = true;
                }
                Some("--no-auto-mount") => options.no_auto_mount = true,
                Some("--dump-io-flight" | "--dump-flight") if options.external_action.is_none() => {
                    options.external_action = Some(ExternalAction::DumpIoFlight);
                }
                Some("--safe-exit" | "--graceful-exit") if options.external_action.is_none() => {
                    options.external_action = Some(ExternalAction::SafeExit);
                }
                _ => {}
            }
        }
        options
    }
}

#[derive(Debug, PartialEq, Eq)]
enum RelaunchAction {
    External(ExternalAction),
    KeepWindowState,
    ShowWindow,
}

fn relaunch_action(args: &[String]) -> RelaunchAction {
    // The plugin forwards argv including the executable name.
    let args = args.get(1..).unwrap_or_default();
    match LaunchOptions::parse(args).external_action {
        Some(action) => RelaunchAction::External(action),
        None if args.is_empty() => RelaunchAction::ShowWindow,
        None => RelaunchAction::KeepWindowState,
    }
}

#[cfg(test)]
mod launch_options_tests {
    use super::*;

    #[test]
    fn parses_external_actions() {
        for flag in ["--dump-io-flight", "--dump-flight"] {
            assert_eq!(
                LaunchOptions::parse(&[flag]).external_action,
                Some(ExternalAction::DumpIoFlight)
            );
            assert_eq!(
                relaunch(&[flag]),
                RelaunchAction::External(ExternalAction::DumpIoFlight)
            );
        }
        for flag in ["--safe-exit", "--graceful-exit"] {
            assert_eq!(
                LaunchOptions::parse(&[flag]).external_action,
                Some(ExternalAction::SafeExit)
            );
            assert_eq!(
                relaunch(&[flag]),
                RelaunchAction::External(ExternalAction::SafeExit)
            );
        }
    }

    #[test]
    fn tray_aliases_start_hidden_and_do_not_raise_the_existing_window() {
        for flag in ["--tray", "--minimized", "--background", "--hidden"] {
            assert_eq!(
                LaunchOptions::parse(&[flag, "--no-auto-mount"]),
                LaunchOptions {
                    start_in_tray: true,
                    no_auto_mount: true,
                    external_action: None,
                }
            );
            assert_eq!(relaunch(&[flag]), RelaunchAction::KeepWindowState);
        }
    }

    #[test]
    fn only_argument_free_relaunch_shows_the_existing_window() {
        assert_eq!(LaunchOptions::parse::<&str>(&[]), LaunchOptions::default());
        assert!(LaunchOptions::parse(&["--no-auto-mount"]).no_auto_mount);
        assert_eq!(relaunch(&[]), RelaunchAction::ShowWindow);
        assert_eq!(
            relaunch(&["--no-auto-mount"]),
            RelaunchAction::KeepWindowState
        );
        assert_eq!(relaunch(&["--unknown"]), RelaunchAction::KeepWindowState);
    }

    #[test]
    fn external_control_takes_precedence_over_launch_flags_and_keeps_the_first_action() {
        let args = ["--tray", "--safe-exit", "--no-auto-mount", "--dump-flight"];
        assert_eq!(
            LaunchOptions::parse(&args),
            LaunchOptions {
                start_in_tray: true,
                no_auto_mount: true,
                external_action: Some(ExternalAction::SafeExit),
            }
        );
        assert_eq!(
            relaunch(&args),
            RelaunchAction::External(ExternalAction::SafeExit)
        );
    }

    fn relaunch(args: &[&str]) -> RelaunchAction {
        let argv: Vec<_> = std::iter::once("winusbpool.exe")
            .chain(args.iter().copied())
            .map(str::to_owned)
            .collect();
        relaunch_action(&argv)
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
                &request,
                &response,
                progress.as_deref(),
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
    let options = LaunchOptions::parse(&args);
    let mut context = tauri::generate_context!();
    if options.start_in_tray || options.external_action.is_some() {
        if let Some(window) = context
            .config_mut()
            .app
            .windows
            .iter_mut()
            .find(|window| window.label == "main")
        {
            // WebView2 can request focus at creation even when the window starts hidden.
            window.focus = false;
        }
    }
    let result = tauri::Builder::default()
        .plugin(tauri_plugin_single_instance::init(
            |app, args, _cwd| match relaunch_action(&args) {
                RelaunchAction::External(ExternalAction::DumpIoFlight) => {
                    state::request_io_flight_dump(app);
                }
                RelaunchAction::External(ExternalAction::SafeExit) => {
                    diagnostics::log("external_control", format_args!("safe-exit requested"));
                    tray::request_exit_silent(app);
                }
                RelaunchAction::KeepWindowState => {
                    diagnostics::log(
                        "external_control",
                        format_args!(
                            "relaunch ignored without activating the window: args={args:?}"
                        ),
                    );
                }
                RelaunchAction::ShowWindow => tray::show_window(app),
            },
        ))
        .plugin(tauri_plugin_updater::Builder::new().build())
        .setup(move |app| {
            if let Some(action) = options.external_action {
                diagnostics::log(
                    "external_control",
                    format_args!("ignored {:?}: no running instance", action),
                );
                app.handle().exit(0);
                return Ok(());
            }
            let state = state::AppState::load(options.start_in_tray, options.no_auto_mount)
                .map_err(std::io::Error::other)?;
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
            if !options.start_in_tray {
                tray::show_window(app.handle());
            }
            if !options.no_auto_mount {
                let app = app.handle().clone();
                tauri::async_runtime::spawn_blocking(move || {
                    commands::try_auto_mount_registered(&app);
                });
            }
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
            commands::config::get_config,
            commands::config::get_app_info,
            updater::check_for_updates,
            updater::install_update,
            commands::config::save_config,
            commands::config::dump_io_flight,
            commands::config::set_recovery_and_hub_settings,
            commands::config::inspect_companion_hubs,
            commands::config::set_hub_external_power,
            commands::config::set_hub_write_limit,
            commands::config::set_volume_hub_override,
            commands::config::set_volume_hub_overrides,
            commands::pools::update_pool_cache,
            commands::config::validate_mount_root,
            commands::config::get_available_drive_letters,
            commands::config::open_in_explorer,
            commands::volumes::list_volumes,
            commands::volumes::benchmark_volumes,
            commands::volumes::cancel_volume_benchmark,
            commands::volumes::list_volume_benchmarks,
            commands::volumes::reset_volume_assignment,
            commands::volumes::inspect_volume_data,
            commands::volumes::cleanup_orphan_usbpool_dir,
            commands::volumes::delete_volume_usbpool_dir,
            commands::volumes::inspect_disk_data,
            commands::volume_ops::switch_volume_to_folder,
            commands::volume_ops::restore_volume_to_letter,
            commands::volume_ops::format_volume_with_backup,
            commands::volume_ops::merge_disk_to_single_ntfs,
            commands::volume_ops::clear_volume_data,
            commands::pools::scan_pools,
            commands::pools::delete_unregistered_pool_storage,
            commands::pools::register_scanned_pool,
            commands::pools::unregister_pool,
            commands::pools::format_pool,
            commands::pools::create_pool_wizard,
            commands::mount::mount_pool,
            commands::mount::unmount_pool,
            commands::mount::unmount_all_pools,
            commands::maintenance::get_pool_detail,
            commands::pools::rebuild_pool_metadata,
            commands::maintenance::compact_pool_slabs,
            commands::maintenance::resync_pool_members,
            commands::maintenance::replace_pool_member,
            commands::maintenance::backup_pool_metadata,
            commands::verify::verify_pool,
            commands::config::cancel_job,
            commands::protection::inspect_protection,
            commands::protection::apply_protection,
            commands::protection::repair_dirty_volumes,
            commands::config::get_logs,
            commands::config::clear_logs,
            commands::config::close_choice,
            commands::config::exit_app,
        ])
        .build(context);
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
