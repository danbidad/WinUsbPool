#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod commands;
mod config;
mod state;
mod tray;

use std::{ffi::OsString, path::PathBuf, sync::atomic::Ordering};

use tauri::{Manager, RunEvent, WindowEvent};

type Result<T> = std::result::Result<T, String>;

fn fallible<T>(result: std::result::Result<T, impl std::fmt::Display>) -> Result<T> {
    result.map_err(|error| error.to_string())
}

fn helper_paths(args: &[OsString]) -> Result<(PathBuf, PathBuf)> {
    let arg = |name| {
        args.windows(2)
            .find(|pair| pair[0] == name)
            .filter(|pair| !pair[1].is_empty())
            .map(|pair| PathBuf::from(&pair[1]))
            .ok_or_else(|| format!("Missing {name} path"))
    };
    Ok((arg("--request")?, arg("--response")?))
}

fn main() -> std::process::ExitCode {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.iter().any(|arg| arg == "__admin-helper") {
        return match helper_paths(&args).and_then(|(request, response)| {
            fallible(usbpool_win::admin::execute_admin_helper(
                &request, &response,
            ))
        }) {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("{error}");
                std::process::ExitCode::FAILURE
            }
        };
    }

    let minimized = args.iter().any(|arg| arg == "--minimized");
    let result = tauri::Builder::default()
        .plugin(tauri_plugin_single_instance::init(|app, args, _cwd| {
            if !args.iter().any(|arg| arg == "--minimized") {
                tray::show_window(app);
            }
        }))
        .setup(move |app| {
            app.manage(state::AppState::load().map_err(std::io::Error::other)?);
            tray::install(app.handle())?;
            if let Err(error) = state::start_monitoring(app.handle()) {
                tray::notify_error(app.handle(), error);
            }
            if minimized {
                let app = app.handle().clone();
                tauri::async_runtime::spawn_blocking(move || {
                    for p in app
                        .state::<state::AppState>()
                        .config()
                        .pools
                        .into_iter()
                        .filter(|p| p.auto_mount)
                    {
                        if let Err(error) = commands::mount_registered(&app, &p.pool_id) {
                            tray::notify_error(&app, format!("{} · {error}", p.name));
                        }
                    }
                });
            } else {
                tray::show_window(app.handle());
            }
            Ok(())
        })
        .on_window_event(|window, event| {
            if let WindowEvent::CloseRequested { api, .. } = event {
                api.prevent_close();
                if window.state::<state::AppState>().config().minimize_to_tray {
                    let _ = window.hide();
                } else {
                    tray::request_exit(window.app_handle());
                }
            }
        })
        .invoke_handler(tauri::generate_handler![
            commands::get_config,
            commands::save_config,
            commands::validate_mount_root,
            commands::get_available_drive_letters,
            commands::open_in_explorer,
            commands::list_volumes,
            commands::inspect_volume_data,
            commands::switch_volume_to_folder,
            commands::restore_volume_to_letter,
            commands::format_volume_with_backup,
            commands::scan_pools,
            commands::register_scanned_pool,
            commands::unregister_pool,
            commands::create_pool_wizard,
            commands::mount_pool,
            commands::unmount_pool,
            commands::get_pool_detail,
            commands::add_pool_member,
            commands::remove_pool_member,
            commands::rebalance_pool,
            commands::verify_pool,
            commands::cancel_job,
            commands::inspect_protection,
            commands::apply_protection,
            commands::exit_app,
        ])
        .build(tauri::generate_context!());
    match result {
        Ok(app) => {
            app.run(|app, event| {
                if let RunEvent::ExitRequested { api, .. } = event {
                    if !app
                        .state::<state::AppState>()
                        .exit_ready
                        .load(Ordering::Acquire)
                    {
                        api.prevent_exit();
                        tray::request_exit(app);
                    }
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
