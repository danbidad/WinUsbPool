use std::sync::atomic::Ordering;

use tauri::{
    menu::{Menu, MenuItem, PredefinedMenuItem},
    tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent},
    AppHandle, Emitter, Manager,
};

use crate::{commands, state::AppState};

const TRAY: &str = "winusbpool";

pub fn show_window(app: &AppHandle) {
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
    }
}

pub fn notify_error(app: &AppHandle, error: String) {
    if let Some(tray) = app.tray_by_id(TRAY) {
        let tooltip: String = format!("WinUsbPool · {error}").chars().take(120).collect();
        let _ = tray.set_tooltip(Some(tooltip));
    }
    let _ = app.emit("app://error", error);
}

pub fn refresh_tray_menu(app: &AppHandle) -> tauri::Result<()> {
    let Some(tray) = app.tray_by_id(TRAY) else {
        return Ok(());
    };
    let state = app.state::<AppState>();
    let config = state.config();
    let active: Vec<_> = state.mounts.lock().unwrap().keys().cloned().collect();
    let draining = state.draining.lock().unwrap().clone();
    let menu = Menu::new(app)?;
    menu.append(&MenuItem::with_id(
        app,
        "show",
        "WinUsbPool 열기",
        true,
        None::<&str>,
    )?)?;
    if !config.pools.is_empty() {
        menu.append(&PredefinedMenuItem::separator(app)?)?;
    }
    for pool in config.pools {
        let mounted = active.contains(&pool.pool_id);
        let action = if mounted {
            "안전 언마운트"
        } else if draining.contains(&pool.pool_id) {
            "드레인 중"
        } else {
            "마운트"
        };
        menu.append(&MenuItem::with_id(
            app,
            format!("toggle:{}", pool.pool_id),
            format!("{} ({}) · {action}", pool.name, pool.mount_point),
            !draining.contains(&pool.pool_id),
            None::<&str>,
        )?)?;
        if mounted {
            menu.append(&MenuItem::with_id(
                app,
                format!("open:{}", pool.pool_id),
                format!("{} 탐색기 열기", pool.mount_point),
                true,
                None::<&str>,
            )?)?;
        }
    }
    menu.append(&PredefinedMenuItem::separator(app)?)?;
    menu.append(&MenuItem::with_id(
        app,
        "quit",
        "모두 안전 언마운트 후 종료",
        true,
        None::<&str>,
    )?)?;
    tray.set_menu(Some(menu))
}

pub fn install(app: &AppHandle) -> tauri::Result<()> {
    TrayIconBuilder::with_id(TRAY)
        .icon(tauri::image::Image::from_bytes(include_bytes!(
            "../icons/32x32.png"
        ))?)
        .tooltip("WinUsbPool")
        .show_menu_on_left_click(false)
        .on_tray_icon_event(|tray, event| {
            if matches!(
                event,
                TrayIconEvent::Click {
                    button: MouseButton::Left,
                    button_state: MouseButtonState::Up,
                    ..
                }
            ) {
                show_window(tray.app_handle());
            }
        })
        .on_menu_event(|app, event| {
            let id = event.id().as_ref();
            match id {
                "show" => show_window(app),
                "quit" => request_exit(app),
                _ => {
                    let Some((action, pool_id)) = id.split_once(':') else {
                        return;
                    };
                    let state = app.state::<AppState>();
                    let point = state
                        .mounts
                        .lock()
                        .unwrap()
                        .get(pool_id)
                        .map(|m| m.mount_point.clone());
                    if action == "open" {
                        if let Some(point) = point {
                            if let Err(error) = commands::explorer(&point) {
                                notify_error(app, error);
                            }
                        }
                    } else if action == "toggle" {
                        let app = app.clone();
                        let pool_id = pool_id.to_owned();
                        tauri::async_runtime::spawn_blocking(move || {
                            let result = if point.is_some() {
                                commands::unmount_registered(&app, &pool_id, false)
                            } else {
                                commands::mount_registered(&app, &pool_id)
                            };
                            if let Err(error) = result {
                                notify_error(&app, error);
                            }
                        });
                    }
                }
            }
        })
        .build(app)?;
    refresh_tray_menu(app)
}

pub fn request_exit(app: &AppHandle) {
    let state = app.state::<AppState>();
    if state.exiting.swap(true, Ordering::AcqRel) {
        return;
    }
    let app = app.clone();
    tauri::async_runtime::spawn_blocking(move || {
        let state = app.state::<AppState>();
        let _guard = state.operation.lock().unwrap();
        let ids: Vec<_> = state.mounts.lock().unwrap().keys().cloned().collect();
        let mut errors = Vec::new();
        for id in ids {
            if let Err(error) = commands::unmount_locked(&app, &state, &id, false) {
                errors.push(error);
            }
        }
        if !errors.is_empty() {
            state.exiting.store(false, Ordering::Release);
            show_window(&app);
            notify_error(&app, errors.join(" / "));
            return;
        }
        state.watcher.lock().unwrap().take();
        state.exit_ready.store(true, Ordering::Release);
        app.exit(0);
    });
}
