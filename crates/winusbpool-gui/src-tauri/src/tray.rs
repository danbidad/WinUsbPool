use std::{
    borrow::Cow,
    collections::BTreeSet,
    sync::atomic::{AtomicBool, Ordering},
};

use tauri::{
    menu::{Menu, MenuItem, PredefinedMenuItem},
    tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent},
    AppHandle, Emitter, Manager,
};

use crate::{
    commands,
    config::RegisteredPool,
    diagnostics,
    i18n::{current_language, t, t_for},
    log::{log, Level},
    state::{AppState, RecoverLock},
    Result,
};

const TRAY: &str = "winusbpool";

fn running_in_tray_tooltip() -> Cow<'static, str> {
    t(
        "WinUsbPool · 트레이에서 실행 중 (아이콘을 클릭하면 열려요)",
        "WinUsbPool · Running in the tray (click the icon to open)",
    )
}

pub fn show_window(app: &AppHandle) {
    if let Some(state) = app.try_state::<AppState>() {
        enable_auto_show(&state.suppress_auto_show);
    }
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.show();
        let _ = window.unminimize();
        let _ = window.set_focus();
    }
    if let Some(tray) = app.tray_by_id(TRAY) {
        let _ = tray.set_tooltip(Some("WinUsbPool"));
    }
}

fn enable_auto_show(suppress_auto_show: &AtomicBool) {
    suppress_auto_show.store(false, Ordering::Release);
}

pub fn hide_window(app: &AppHandle) -> Result<()> {
    if let Some(window) = app.get_webview_window("main") {
        crate::fallible(window.hide())?;
    }
    if let Some(tray) = app.tray_by_id(TRAY) {
        let _ = tray.set_tooltip(Some(running_in_tray_tooltip()));
    }
    log(
        app,
        Level::Info,
        t("트레이에서 계속 실행 중", "Running in the tray."),
    );
    Ok(())
}

pub fn notify_error(app: &AppHandle, error: String) {
    record_tray_error(app, &error);
    let _ = app.emit("app://error", error);
}

fn record_tray_error(app: &AppHandle, error: &str) {
    log(app, Level::Error, error);
    if let Some(tray) = app.tray_by_id(TRAY) {
        let tooltip: String = format!("WinUsbPool · {error}").chars().take(120).collect();
        let _ = tray.set_tooltip(Some(tooltip));
    }
}

#[derive(Debug, PartialEq, Eq)]
enum TrayMenuEntry {
    Separator,
    Item {
        id: String,
        label: String,
        enabled: bool,
    },
}

impl TrayMenuEntry {
    fn item(id: impl Into<String>, label: impl Into<String>, enabled: bool) -> Self {
        Self::Item {
            id: id.into(),
            label: label.into(),
            enabled,
        }
    }
}

fn tray_menu_entries(
    pools: &[RegisteredPool],
    mounted: &BTreeSet<String>,
    mounting: &BTreeSet<String>,
    draining: &BTreeSet<String>,
    language: &str,
    expired: bool,
) -> Vec<TrayMenuEntry> {
    use TrayMenuEntry::Separator;

    let label = |ko: &'static str, en: &'static str| t_for(language, ko, en);
    let mut entries = vec![TrayMenuEntry::item(
        "show",
        label("열기", "Open WinUsbPool").into_owned(),
        true,
    )];
    let mut mounted_count = 0;
    for pool in if expired { &[] } else { pools } {
        entries.push(Separator);
        let is_mounted = mounted.contains(&pool.pool_id);
        let is_mounting = mounting.contains(&pool.pool_id);
        let is_draining = draining.contains(&pool.pool_id);
        let action = if is_draining {
            label("드레인 중", "Draining")
        } else if is_mounting {
            label("마운트 중", "Mounting")
        } else if is_mounted {
            label("안전 언마운트", "Safely unmount")
        } else {
            label("마운트", "Mount")
        };
        entries.push(TrayMenuEntry::item(
            format!("toggle:{}", pool.pool_id),
            format!("{} ({}) · {action}", pool.name, pool.mount_point),
            !is_draining && !is_mounting,
        ));
        if is_mounted {
            mounted_count += 1;
            let point = &pool.mount_point;
            let open_label = label("탐색기에서 {point} 열기", "Open {point} in File Explorer")
                .replace("{point}", point);
            entries.push(TrayMenuEntry::item(
                format!("open:{}", pool.pool_id),
                open_label,
                true,
            ));
        }
    }
    if mounted_count >= 2 {
        entries.push(Separator);
        entries.push(TrayMenuEntry::item(
            "unmount_all",
            label("모두 안전 언마운트", "Safely unmount all").into_owned(),
            true,
        ));
    }
    entries.push(Separator);
    entries.push(TrayMenuEntry::item(
        "quit",
        label(
            "완전 종료 (모두 안전 언마운트)",
            "Quit completely (safely unmount all)",
        )
        .into_owned(),
        true,
    ));
    entries
}

pub fn refresh_tray_menu(app: &AppHandle) -> tauri::Result<()> {
    let Some(tray) = app.tray_by_id(TRAY) else {
        return Ok(());
    };
    let state = app.state::<AppState>();
    let config = state.config();
    let mounted = state.mounts.lock_recover().keys().cloned().collect();
    let mounting = state.mounting.lock_recover().clone();
    let draining = state.draining.lock_recover().clone();
    let menu = Menu::new(app)?;
    for entry in tray_menu_entries(
        &config.pools,
        &mounted,
        &mounting,
        &draining,
        current_language(),
        commands::is_usage_expired(),
    ) {
        match entry {
            TrayMenuEntry::Separator => menu.append(&PredefinedMenuItem::separator(app)?)?,
            TrayMenuEntry::Item { id, label, enabled } => {
                menu.append(&MenuItem::with_id(app, id, label, enabled, None::<&str>)?)?;
            }
        }
    }
    tray.set_menu(Some(menu))
}

pub fn install(app: &AppHandle) -> tauri::Result<()> {
    let started_in_tray = app
        .state::<AppState>()
        .started_in_tray
        .load(Ordering::Acquire);
    TrayIconBuilder::with_id(TRAY)
        .icon(tauri::image::Image::from_bytes(include_bytes!(
            "../icons/32x32.png"
        ))?)
        .tooltip(if started_in_tray {
            running_in_tray_tooltip()
        } else {
            Cow::Borrowed("WinUsbPool")
        })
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
                _ if commands::is_usage_expired() => return,
                "unmount_all" => {
                    let app = app.clone();
                    tauri::async_runtime::spawn_blocking(move || {
                        if let Err(error) = commands::unmount_all_registered(&app, false) {
                            notify_error(&app, error);
                        }
                    });
                }
                _ => {
                    let Some((action, pool_id)) = id.split_once(':') else {
                        return;
                    };
                    let state = app.state::<AppState>();
                    let point = state
                        .mounts
                        .lock_recover()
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
    if started_in_tray {
        let message = t(
            "WinUsbPool이 트레이에서 숨김 상태로 시작했어요.",
            "WinUsbPool started hidden in the tray.",
        );
        diagnostics::log("startup", format_args!("{message}"));
        log(app, Level::Info, message);
    }
    refresh_tray_menu(app)
}

fn clear_exiting_if_mounts_remain(exiting: &AtomicBool, mounts_remain: bool) {
    if mounts_remain {
        exiting.store(false, Ordering::Release);
    }
}

fn quit_after_unmount(exiting: &AtomicBool, mounts_remain: bool, errors: &[String]) -> bool {
    let blocked = mounts_remain || !errors.is_empty();
    clear_exiting_if_mounts_remain(exiting, blocked);
    !blocked
}

pub fn request_exit(app: &AppHandle) {
    request_exit_with_options(app, true);
}

pub fn request_exit_silent(app: &AppHandle) {
    request_exit_with_options(app, false);
}

fn show_on_exit_error(show_on_error: bool, suppress_auto_show: &AtomicBool) -> bool {
    show_on_error && !suppress_auto_show.load(Ordering::Acquire)
}

pub fn request_exit_with_options(app: &AppHandle, show_on_error: bool) {
    let Some(state) = app.try_state::<AppState>() else {
        return;
    };
    if state.exiting.swap(true, Ordering::AcqRel) {
        return;
    }
    log(
        app,
        Level::Info,
        t("완전 종료를 요청했어요.", "Quit requested."),
    );
    let app = app.clone();
    tauri::async_runtime::spawn_blocking(move || {
        let Some(state) = app.try_state::<AppState>() else {
            return;
        };
        let (errors, can_quit) = {
            let _guard = state.operation.lock_recover();
            let errors = commands::unmount_all_locked(&state, |id| {
                commands::unmount_locked(&app, &state, id, true)
            });
            let mounts_remain = !state.mounts.lock_recover().is_empty();
            let can_quit = quit_after_unmount(&state.exiting, mounts_remain, &errors);
            (errors, can_quit)
        };
        if !can_quit {
            let error = if errors.is_empty() {
                t(
                    "마운트된 풀이 남아 있어 종료할 수 없어요.",
                    "Cannot quit while pools remain mounted.",
                )
                .into_owned()
            } else {
                errors.join(" / ")
            };
            diagnostics::log("shutdown", format_args!("{error}"));
            if show_on_exit_error(show_on_error, &state.suppress_auto_show) {
                show_window(&app);
                notify_error(&app, error);
            } else {
                record_tray_error(&app, &error);
            }
            return;
        }
        let watcher = state.watcher.lock_recover().take();
        drop(watcher);
        state.exit_ready.store(true, Ordering::Release);
        log(
            &app,
            Level::Info,
            t("WinUsbPool을 종료해요.", "WinUsbPool is exiting."),
        );
        app.exit(0);
    });
}

pub fn request_fast_shutdown(app: &AppHandle) {
    let state = app.state::<AppState>();
    if state.exiting.swap(true, Ordering::AcqRel) {
        return;
    }

    finish_fast_shutdown(app);
    // Drop outside the lock. The watcher recognizes its own callback thread.
    let watcher = state.watcher.lock_recover().take();
    drop(watcher);
    app.exit(0);
}

pub fn finish_fast_shutdown(app: &AppHandle) {
    let state = app.state::<AppState>();
    state.exiting.store(true, Ordering::Release);
    let errors = {
        let _guard = state.operation.lock_recover();
        if state.exit_ready.load(Ordering::Acquire) {
            return;
        }
        // A failed graceful quit can clear the flag while this call waits for the lock.
        state.exiting.store(true, Ordering::Release);
        let errors = commands::unmount_all_locked(&state, |id| {
            commands::unmount_locked(app, &state, id, false)
        });
        state.exit_ready.store(true, Ordering::Release);
        errors
    };
    for error in errors {
        log(app, Level::Error, error);
    }
    log(
        app,
        Level::Info,
        t(
            "Windows 종료 요청을 처리했어요.",
            "Windows shutdown handled.",
        ),
    );
}

#[cfg(test)]
mod tests {
    use super::{
        enable_auto_show, quit_after_unmount, show_on_exit_error, tray_menu_entries, TrayMenuEntry,
    };
    use crate::config::{default_cache_mb, default_ram_cache_mb, MountMode, RegisteredPool};
    use std::{
        collections::BTreeSet,
        sync::atomic::{AtomicBool, Ordering},
    };
    use usbpool_core::{CacheMode, CompressionCodec};
    use TrayMenuEntry::Separator;

    #[test]
    fn only_an_interactive_quit_without_suppression_can_show_an_exit_error() {
        let suppress_auto_show = AtomicBool::new(true);
        assert!(!show_on_exit_error(false, &suppress_auto_show));
        assert!(!show_on_exit_error(true, &suppress_auto_show));
        suppress_auto_show.store(false, Ordering::Release);
        assert!(!show_on_exit_error(false, &suppress_auto_show));
        assert!(show_on_exit_error(true, &suppress_auto_show));
    }

    #[test]
    fn opening_window_after_tray_launch_restores_interactive_exit_errors() {
        let suppress_auto_show = AtomicBool::new(true);
        assert!(!show_on_exit_error(true, &suppress_auto_show));
        enable_auto_show(&suppress_auto_show);
        assert!(show_on_exit_error(true, &suppress_auto_show));
        assert!(!show_on_exit_error(false, &suppress_auto_show));
    }

    #[test]
    fn quit_remains_requested_after_all_mounts_are_detached() {
        let exiting = AtomicBool::new(true);
        assert!(quit_after_unmount(&exiting, false, &[]));
        assert!(exiting.load(Ordering::Acquire));
    }

    #[test]
    fn quit_is_cleared_if_a_mount_remains() {
        let exiting = AtomicBool::new(true);
        assert!(!quit_after_unmount(&exiting, true, &[]));
        assert!(!exiting.load(Ordering::Acquire));
    }

    #[test]
    fn quit_can_be_retried_after_a_failed_unmount_detaches_the_last_mount() {
        let exiting = AtomicBool::new(true);
        assert!(!quit_after_unmount(
            &exiting,
            false,
            &["USB shutdown timed out".into()]
        ));
        assert!(!exiting.load(Ordering::Acquire));
        exiting.store(true, Ordering::Release);
        assert!(quit_after_unmount(&exiting, false, &[]));
    }

    fn pool(id: &str, name: &str, point: &str) -> RegisteredPool {
        RegisteredPool {
            pool_id: id.into(),
            name: name.into(),
            meta_dir: id.into(),
            mount_point: point.into(),
            mount_mode: MountMode::Disk,
            auto_mount: false,
            raid_mode: None,
            reserve_percent: None,
            cache_mode: CacheMode::WriteBack,
            ram_cache_mb: default_ram_cache_mb(),
            cache_mb: default_cache_mb(),
            compression: CompressionCodec::None,
            pending_compression: None,
        }
    }

    #[test]
    fn tray_lists_each_pool_and_offers_bulk_unmount_for_two_mounts() {
        // Each pool gets its own toggle. Mounted pools also get an Explorer item,
        // and a drain in progress disables that pool's toggle.
        let pools = [
            pool("archive", "Archive", "X:"),
            pool("media", "Media", "Y:"),
            pool("photos", "Photos", "Z:"),
            pool("backup", "Backup", "W:"),
        ];
        let mounted = BTreeSet::from(["archive".into(), "media".into()]);
        let mounting = BTreeSet::new();
        let draining = BTreeSet::from(["photos".into()]);
        let item = TrayMenuEntry::item;
        assert_eq!(
            tray_menu_entries(&pools, &mounted, &mounting, &draining, "en", false),
            vec![
                item("show", "Open WinUsbPool", true),
                Separator,
                item("toggle:archive", "Archive (X:) · Safely unmount", true),
                item("open:archive", "Open X: in File Explorer", true),
                Separator,
                item("toggle:media", "Media (Y:) · Safely unmount", true),
                item("open:media", "Open Y: in File Explorer", true),
                Separator,
                item("toggle:photos", "Photos (Z:) · Draining", false),
                Separator,
                item("toggle:backup", "Backup (W:) · Mount", true),
                Separator,
                item("unmount_all", "Safely unmount all", true),
                Separator,
                item("quit", "Quit completely (safely unmount all)", true),
            ]
        );
    }

    #[test]
    fn tray_omits_bulk_unmount_with_only_one_mounted_pool() {
        // A detached pool that's still draining does not count as a mounted pool.
        let pools = [pool("media", "미디어", "Y:"), pool("photos", "사진", "Z:")];
        let mounted = BTreeSet::from(["media".into()]);
        let mounting = BTreeSet::new();
        let draining = BTreeSet::from(["photos".into()]);
        let item = TrayMenuEntry::item;
        assert_eq!(
            tray_menu_entries(&pools, &mounted, &mounting, &draining, "ko", false),
            vec![
                item("show", "열기", true),
                Separator,
                item("toggle:media", "미디어 (Y:) · 안전 언마운트", true),
                item("open:media", "탐색기에서 Y: 열기", true),
                Separator,
                item("toggle:photos", "사진 (Z:) · 드레인 중", false),
                Separator,
                item("quit", "완전 종료 (모두 안전 언마운트)", true),
            ]
        );
    }

    #[test]
    fn tray_without_registered_pools_shows_open_and_quit() {
        // The shared actions are available even before the user registers a pool.
        assert_eq!(
            tray_menu_entries(
                &[],
                &BTreeSet::new(),
                &BTreeSet::new(),
                &BTreeSet::new(),
                "ko",
                false
            ),
            vec![
                TrayMenuEntry::item("show", "열기", true),
                Separator,
                TrayMenuEntry::item("quit", "완전 종료 (모두 안전 언마운트)", true),
            ]
        );
    }

    #[test]
    fn expired_tray_only_offers_open_and_quit() {
        let pools = [pool("media", "Media", "Y:"), pool("photos", "Photos", "Z:")];
        let mounted = BTreeSet::from(["media".into(), "photos".into()]);
        assert_eq!(
            tray_menu_entries(
                &pools,
                &mounted,
                &BTreeSet::new(),
                &BTreeSet::new(),
                "en",
                true
            ),
            vec![
                TrayMenuEntry::item("show", "Open WinUsbPool", true),
                Separator,
                TrayMenuEntry::item("quit", "Quit completely (safely unmount all)", true),
            ]
        );
    }
}
