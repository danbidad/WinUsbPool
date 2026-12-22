use std::{
    cell::Cell,
    ffi::OsStr,
    os::windows::ffi::OsStrExt,
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{mpsc, Arc, Mutex},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use usbpool_win::autoplay::CANCEL_AUTOPLAY_CLSID_FIELDS;
use uuid::Uuid;
use windows::{
    core::{implement, w, Error, IUnknown, Interface, GUID, PCWSTR},
    Win32::{
        Foundation::{GetLastError, SetLastError, HWND, LPARAM, LRESULT, S_FALSE, WPARAM},
        System::{
            Com::{
                CoInitializeEx, CoUninitialize, CreateClassMoniker, GetRunningObjectTable,
                COINIT_APARTMENTTHREADED, ROTFLAGS_REGISTRATIONKEEPSALIVE,
            },
            LibraryLoader::GetModuleHandleW,
            Threading::GetCurrentThreadId,
        },
        UI::{
            Shell::{
                DefSubclassProc, IQueryCancelAutoPlay, IQueryCancelAutoPlay_Impl,
                RemoveWindowSubclass, SetWindowSubclass,
            },
            WindowsAndMessaging::{
                CreateWindowExW, DefWindowProcW, DestroyWindow, DispatchMessageW, GetMessageW,
                GetWindowLongPtrW, IsWindow, KillTimer, PostMessageW, PostQuitMessage,
                PostThreadMessageW, RegisterClassW, RegisterWindowMessageW, SendMessageTimeoutW,
                SetTimer, SetWindowLongPtrW, UnregisterClassW, GWLP_USERDATA, HWND_MESSAGE, MSG,
                SMTO_ABORTIFHUNG, WINDOW_EX_STYLE, WINDOW_STYLE, WM_APP, WM_CLOSE, WM_DESTROY,
                WM_NCDESTROY, WM_QUIT, WM_TIMER, WNDCLASSW,
            },
        },
    },
};

const AUTOPLAY_GRACE_PERIOD: Duration = Duration::from_secs(15);
const SUBCLASS_ID: usize = 0x5755_5041; // "WUPA"
const WM_APP_SYNC: u32 = WM_APP + 1;
const TIMER_REVOKE: usize = 1;
const SYNC_TIMEOUT_MS: u32 = 500;

fn cancel_autoplay_clsid() -> GUID {
    let (d1, d2, d3, d4) = CANCEL_AUTOPLAY_CLSID_FIELDS;
    GUID::from_values(d1, d2, d3, d4)
}

#[derive(Default)]
struct SuppressInner {
    active_holds: usize,
    grace_until: Option<Instant>,
}

#[derive(Default)]
struct SuppressState {
    inner: Mutex<SuppressInner>,
}

impl SuppressState {
    fn is_suppressed(&self) -> bool {
        self.is_suppressed_at(Instant::now())
    }

    fn is_suppressed_at(&self, now: Instant) -> bool {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if inner.active_holds > 0 {
            return true;
        }
        match inner.grace_until {
            Some(until) if now < until => true,
            Some(_) => {
                inner.grace_until = None;
                false
            }
            None => false,
        }
    }

    fn begin_hold(&self) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.active_holds += 1;
        inner.grace_until = None;
    }

    fn end_hold(&self, grace: Duration) {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner.active_holds = inner.active_holds.saturating_sub(1);
        if inner.active_holds == 0 && !grace.is_zero() {
            let until = Instant::now() + grace;
            inner.grace_until = Some(match inner.grace_until {
                Some(existing) if existing > until => existing,
                _ => until,
            });
        }
    }

    fn grace_timer_ms(&self, now: Instant) -> Option<u32> {
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if inner.active_holds > 0 {
            return None;
        }
        let until = inner.grace_until?;
        if now >= until {
            inner.grace_until = None;
            return None;
        }
        let remaining = until.saturating_duration_since(now).as_millis();
        Some(remaining.clamp(50, u32::MAX as u128) as u32)
    }
}

/// Suppresses Windows Explorer AutoPlay popups during volume/partition operations
/// and for a short grace period afterward, using both:
/// 1. Foreground `QueryCancelAutoPlay` window message interception on the main GUI window.
/// 2. Background `IQueryCancelAutoPlay` registration in the COM Running Object Table.
pub struct AutoPlaySuppressor {
    state: Arc<SuppressState>,
    clsid: GUID,
    grace: Duration,
    worker: Mutex<Option<RotWorker>>,
}

impl Default for AutoPlaySuppressor {
    fn default() -> Self {
        Self::with_clsid_and_grace(cancel_autoplay_clsid(), AUTOPLAY_GRACE_PERIOD)
    }
}

impl AutoPlaySuppressor {
    pub fn new() -> Self {
        Self::default()
    }

    fn with_clsid_and_grace(clsid: GUID, grace: Duration) -> Self {
        Self {
            state: Arc::new(SuppressState::default()),
            clsid,
            grace,
            worker: Mutex::new(None),
        }
    }

    /// Installs the foreground `QueryCancelAutoPlay` subclass on the given top-level window.
    /// Must be called on the thread that created `hwnd`.
    pub fn attach_window(&self, hwnd: HWND) -> Result<(), String> {
        let cancel_msg = unsafe { RegisterWindowMessageW(w!("QueryCancelAutoPlay")) };
        if cancel_msg == 0 {
            return Err(format!(
                "RegisterWindowMessageW(QueryCancelAutoPlay) failed: {}",
                std::io::Error::last_os_error()
            ));
        }
        let ctx = Box::into_raw(Box::new(SubclassContext {
            cancel_msg,
            state: Arc::clone(&self.state),
        }));
        let installed = unsafe {
            SetWindowSubclass(hwnd, Some(window_subclass_proc), SUBCLASS_ID, ctx as usize)
        };
        if !installed.as_bool() {
            unsafe { drop(Box::from_raw(ctx)) };
            return Err("SetWindowSubclass failed for QueryCancelAutoPlay".into());
        }
        Ok(())
    }

    /// Holds AutoPlay suppression active until the returned guard is dropped,
    /// after which suppression remains active for the grace period.
    pub fn hold(&self) -> AutoPlayGuard {
        self.state.begin_hold();
        let sync_target = self.ensure_worker_target();
        if let Some((hwnd_raw, thread_id)) = sync_target {
            sync_worker_now(hwnd_raw, thread_id);
        }
        AutoPlayGuard {
            state: Arc::clone(&self.state),
            grace: self.grace,
            worker_hwnd: sync_target.map(|(hwnd_raw, _)| hwnd_raw),
        }
    }

    fn ensure_worker_target(&self) -> Option<(usize, u32)> {
        let mut slot = self
            .worker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if slot.is_none() {
            match RotWorker::start(Arc::clone(&self.state), self.clsid) {
                Ok(worker) => *slot = Some(worker),
                Err(_) => return None,
            }
        }
        slot.as_ref().map(|w| (w.window, w.thread_id))
    }

    #[cfg(test)]
    fn is_suppressed(&self) -> bool {
        self.state.is_suppressed()
    }
}

pub struct AutoPlayGuard {
    state: Arc<SuppressState>,
    grace: Duration,
    worker_hwnd: Option<usize>,
}

impl Drop for AutoPlayGuard {
    fn drop(&mut self) {
        self.state.end_hold(self.grace);
        if let Some(hwnd_raw) = self.worker_hwnd {
            let _ = unsafe {
                PostMessageW(
                    Some(HWND(hwnd_raw as *mut _)),
                    WM_APP_SYNC,
                    WPARAM(0),
                    LPARAM(0),
                )
            };
        }
    }
}

struct SubclassContext {
    cancel_msg: u32,
    state: Arc<SuppressState>,
}

unsafe extern "system" fn window_subclass_proc(
    hwnd: HWND,
    umsg: u32,
    wparam: WPARAM,
    lparam: LPARAM,
    uidsubclass: usize,
    dwrefdata: usize,
) -> LRESULT {
    let ctx = dwrefdata as *mut SubclassContext;
    if umsg == WM_NCDESTROY {
        let _ = unsafe { RemoveWindowSubclass(hwnd, Some(window_subclass_proc), uidsubclass) };
        if !ctx.is_null() {
            unsafe { drop(Box::from_raw(ctx)) };
        }
        return unsafe { DefSubclassProc(hwnd, umsg, wparam, lparam) };
    }
    if !ctx.is_null() {
        let cancel = catch_unwind(AssertUnwindSafe(|| {
            let ctx = unsafe { &*ctx };
            ctx.cancel_msg != 0 && umsg == ctx.cancel_msg && ctx.state.is_suppressed()
        }))
        .unwrap_or(false);
        if cancel {
            return LRESULT(1);
        }
    }
    unsafe { DefSubclassProc(hwnd, umsg, wparam, lparam) }
}

fn sync_worker_now(hwnd_raw: usize, thread_id: u32) {
    let hwnd = HWND(hwnd_raw as *mut _);
    if unsafe { GetCurrentThreadId() } == thread_id {
        let _ = unsafe { PostMessageW(Some(hwnd), WM_APP_SYNC, WPARAM(0), LPARAM(0)) };
        return;
    }
    let mut ignored = 0usize;
    let _ = unsafe {
        SendMessageTimeoutW(
            hwnd,
            WM_APP_SYNC,
            WPARAM(0),
            LPARAM(0),
            SMTO_ABORTIFHUNG,
            SYNC_TIMEOUT_MS,
            Some(&mut ignored),
        )
    };
}

#[implement(IQueryCancelAutoPlay)]
struct CancelAutoPlayHandler {
    state: Arc<SuppressState>,
}

impl IQueryCancelAutoPlay_Impl for CancelAutoPlayHandler_Impl {
    fn AllowAutoPlay(
        &self,
        _pszpath: &PCWSTR,
        _dwcontenttype: u32,
        _pszlabel: &PCWSTR,
        _dwserialnumber: u32,
    ) -> windows::core::Result<()> {
        if self.state.is_suppressed() {
            Err(Error::from_hresult(S_FALSE))
        } else {
            Ok(())
        }
    }
}

struct RotWorker {
    window: usize,
    thread_id: u32,
    thread: Option<JoinHandle<()>>,
}

impl RotWorker {
    fn start(state: Arc<SuppressState>, clsid: GUID) -> Result<Self, String> {
        let (tx, rx) = mpsc::sync_channel(0);
        let worker = thread::Builder::new()
            .name("usbpool-autoplay".into())
            .spawn(move || {
                let _com = match ComStaGuard::init() {
                    Ok(guard) => guard,
                    Err(error) => {
                        let _ = tx.send(Err(error));
                        return;
                    }
                };
                let handler: IQueryCancelAutoPlay = CancelAutoPlayHandler {
                    state: Arc::clone(&state),
                }
                .into();
                let worker_state = WorkerWindowState {
                    state,
                    clsid,
                    handler,
                    rot_cookie: Cell::new(None),
                };
                let window = match MessageWindow::create(&worker_state) {
                    Ok(window) => window,
                    Err(error) => {
                        let _ = tx.send(Err(error));
                        return;
                    }
                };
                let thread_id = unsafe { GetCurrentThreadId() };
                if tx.send(Ok((window.handle.0 as usize, thread_id))).is_err() {
                    worker_state.revoke();
                    return;
                }
                let mut msg = MSG::default();
                while unsafe { GetMessageW(&mut msg, None, 0, 0) }.0 > 0 {
                    unsafe { DispatchMessageW(&msg) };
                }
                worker_state.revoke();
            })
            .map_err(|error| error.to_string())?;

        match rx.recv() {
            Ok(Ok((window, thread_id))) => Ok(Self {
                window,
                thread_id,
                thread: Some(worker),
            }),
            result => {
                let _ = worker.join();
                Err(match result {
                    Ok(Err(error)) => error,
                    _ => "autoplay worker exited during initialization".into(),
                })
            }
        }
    }
}

impl Drop for RotWorker {
    fn drop(&mut self) {
        let hwnd = HWND(self.window as *mut _);
        if unsafe { PostMessageW(Some(hwnd), WM_CLOSE, WPARAM(0), LPARAM(0)) }.is_err() {
            let _ = unsafe { PostThreadMessageW(self.thread_id, WM_QUIT, WPARAM(0), LPARAM(0)) };
        }
        if let Some(worker) = self.thread.take() {
            if worker.thread().id() != thread::current().id() {
                let _ = worker.join();
            }
        }
    }
}

struct ComStaGuard;

impl ComStaGuard {
    fn init() -> Result<Self, String> {
        let hr = unsafe { CoInitializeEx(None, COINIT_APARTMENTTHREADED) };
        if hr.is_err() {
            return Err(format!("CoInitializeEx failed: {hr:?}"));
        }
        Ok(Self)
    }
}

impl Drop for ComStaGuard {
    fn drop(&mut self) {
        unsafe { CoUninitialize() };
    }
}

struct WorkerWindowState {
    state: Arc<SuppressState>,
    clsid: GUID,
    handler: IQueryCancelAutoPlay,
    rot_cookie: Cell<Option<u32>>,
}

impl WorkerWindowState {
    fn sync(&self, hwnd: HWND) {
        let now = Instant::now();
        if self.state.is_suppressed_at(now) {
            self.register();
            if let Some(ms) = self.state.grace_timer_ms(now) {
                unsafe { SetTimer(Some(hwnd), TIMER_REVOKE, ms, None) };
            } else {
                let _ = unsafe { KillTimer(Some(hwnd), TIMER_REVOKE) };
            }
        } else {
            let _ = unsafe { KillTimer(Some(hwnd), TIMER_REVOKE) };
            self.revoke();
        }
    }

    fn register(&self) {
        if self.rot_cookie.get().is_some() {
            return;
        }
        let Ok(moniker) = (unsafe { CreateClassMoniker(&self.clsid) }) else {
            return;
        };
        let Ok(rot) = (unsafe { GetRunningObjectTable(0) }) else {
            return;
        };
        let unknown: IUnknown = self.handler.cast().expect("COM object implements IUnknown");
        if let Ok(cookie) =
            unsafe { rot.Register(ROTFLAGS_REGISTRATIONKEEPSALIVE, &unknown, &moniker) }
        {
            self.rot_cookie.set(Some(cookie));
        }
    }

    fn revoke(&self) {
        let Some(cookie) = self.rot_cookie.take() else {
            return;
        };
        if let Ok(rot) = unsafe { GetRunningObjectTable(0) } {
            let _ = unsafe { rot.Revoke(cookie) };
        }
    }
}

struct MessageWindow {
    class: Vec<u16>,
    module: windows::Win32::Foundation::HINSTANCE,
    handle: HWND,
}

impl MessageWindow {
    fn create(state: &WorkerWindowState) -> Result<Self, String> {
        let class = wide(&format!("UsbPoolAutoPlay-{}", Uuid::new_v4()));
        let module = unsafe { GetModuleHandleW(None) }
            .map_err(|error| error.to_string())?
            .into();
        let descriptor = WNDCLASSW {
            lpfnWndProc: Some(worker_window_proc),
            hInstance: module,
            lpszClassName: PCWSTR(class.as_ptr()),
            ..Default::default()
        };
        if unsafe { RegisterClassW(&descriptor) } == 0 {
            return Err(std::io::Error::last_os_error().to_string());
        }
        let handle = unsafe {
            CreateWindowExW(
                WINDOW_EX_STYLE(0),
                PCWSTR(class.as_ptr()),
                PCWSTR(class.as_ptr()),
                WINDOW_STYLE(0),
                0,
                0,
                0,
                0,
                Some(HWND_MESSAGE),
                None,
                Some(module),
                None,
            )
        }
        .map_err(|error| {
            let _ = unsafe { UnregisterClassW(PCWSTR(class.as_ptr()), Some(module)) };
            error.to_string()
        })?;
        unsafe {
            SetLastError(windows::Win32::Foundation::NO_ERROR);
            if SetWindowLongPtrW(
                handle,
                GWLP_USERDATA,
                (state as *const WorkerWindowState) as isize,
            ) == 0
                && GetLastError().0 != 0
            {
                let error = std::io::Error::last_os_error().to_string();
                let _ = DestroyWindow(handle);
                let _ = UnregisterClassW(PCWSTR(class.as_ptr()), Some(module));
                return Err(error);
            }
        }
        Ok(Self {
            class,
            module,
            handle,
        })
    }
}

impl Drop for MessageWindow {
    fn drop(&mut self) {
        unsafe {
            if !self.handle.0.is_null() && IsWindow(Some(self.handle)).as_bool() {
                let _ = DestroyWindow(self.handle);
            }
            let _ = UnregisterClassW(PCWSTR(self.class.as_ptr()), Some(self.module));
        }
    }
}

unsafe extern "system" fn worker_window_proc(
    hwnd: HWND,
    msg: u32,
    wparam: WPARAM,
    lparam: LPARAM,
) -> LRESULT {
    let state =
        unsafe { (GetWindowLongPtrW(hwnd, GWLP_USERDATA) as *const WorkerWindowState).as_ref() };
    match msg {
        WM_APP_SYNC => {
            if let Some(state) = state {
                let _ = catch_unwind(AssertUnwindSafe(|| state.sync(hwnd)));
            }
            LRESULT(0)
        }
        WM_TIMER if wparam.0 == TIMER_REVOKE => {
            if let Some(state) = state {
                let _ = catch_unwind(AssertUnwindSafe(|| state.sync(hwnd)));
            }
            LRESULT(0)
        }
        WM_CLOSE => {
            let _ = unsafe { KillTimer(Some(hwnd), TIMER_REVOKE) };
            if let Some(state) = state {
                let _ = catch_unwind(AssertUnwindSafe(|| state.revoke()));
            }
            let _ = unsafe { DestroyWindow(hwnd) };
            LRESULT(0)
        }
        WM_DESTROY => {
            unsafe { PostQuitMessage(0) };
            LRESULT(0)
        }
        _ => unsafe { DefWindowProcW(hwnd, msg, wparam, lparam) },
    }
}

fn wide(value: &str) -> Vec<u16> {
    OsStr::new(value).encode_wide().chain([0]).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use windows::Win32::Foundation::S_OK;
    use windows::Win32::UI::WindowsAndMessaging::{SendMessageW, WS_OVERLAPPED};

    fn test_clsid() -> GUID {
        let id = Uuid::new_v4();
        let (d1, d2, d3, d4) = id.as_fields();
        GUID::from_values(d1, d2, d3, *d4)
    }

    unsafe extern "system" fn test_wnd_proc(
        hwnd: HWND,
        msg: u32,
        wparam: WPARAM,
        lparam: LPARAM,
    ) -> LRESULT {
        unsafe { DefWindowProcW(hwnd, msg, wparam, lparam) }
    }

    #[test]
    fn suppressor_tracks_nested_holds_and_grace_period() {
        let suppressor =
            AutoPlaySuppressor::with_clsid_and_grace(test_clsid(), Duration::from_millis(80));
        assert!(!suppressor.is_suppressed());

        let g1 = suppressor.hold();
        let g2 = suppressor.hold();
        assert!(suppressor.is_suppressed());

        drop(g1);
        assert!(suppressor.is_suppressed());

        drop(g2);
        assert!(
            suppressor.is_suppressed(),
            "grace period should remain active"
        );

        thread::sleep(Duration::from_millis(120));
        assert!(!suppressor.is_suppressed(), "grace period should expire");
    }

    fn raw_allow_autoplay(handler: &IQueryCancelAutoPlay) -> windows::core::HRESULT {
        unsafe {
            (Interface::vtable(handler).AllowAutoPlay)(
                handler.as_raw(),
                w!("E:\\"),
                0,
                w!("USB"),
                0,
            )
        }
    }

    #[test]
    fn com_handler_returns_s_false_only_when_suppressed() {
        let suppressor = AutoPlaySuppressor::with_clsid_and_grace(test_clsid(), Duration::ZERO);
        let handler: IQueryCancelAutoPlay = CancelAutoPlayHandler {
            state: Arc::clone(&suppressor.state),
        }
        .into();

        assert_eq!(raw_allow_autoplay(&handler), S_OK);

        let guard = suppressor.hold();
        assert_eq!(raw_allow_autoplay(&handler), S_FALSE);

        drop(guard);
        assert_eq!(raw_allow_autoplay(&handler), S_OK);
    }

    #[test]
    fn rot_worker_registers_and_revokes_iquery_cancel_autoplay() {
        let _com = ComStaGuard::init().unwrap();
        let clsid = test_clsid();
        let suppressor = AutoPlaySuppressor::with_clsid_and_grace(clsid, Duration::from_millis(60));
        let moniker = unsafe { CreateClassMoniker(&clsid) }.unwrap();
        let rot = unsafe { GetRunningObjectTable(0) }.unwrap();

        assert!(unsafe { rot.GetObject(&moniker) }.is_err());

        let guard = suppressor.hold();
        let unknown = unsafe { rot.GetObject(&moniker) }.expect("handler registered in ROT");
        let handler: IQueryCancelAutoPlay = unknown.cast().unwrap();
        assert_eq!(raw_allow_autoplay(&handler), S_FALSE);

        drop(guard);
        let deadline = Instant::now() + Duration::from_secs(2);
        while unsafe { rot.GetObject(&moniker) }.is_ok() {
            assert!(
                Instant::now() < deadline,
                "ROT registration was not revoked after grace period"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    #[test]
    fn window_subclass_intercepts_query_cancel_autoplay_message() {
        let suppressor = AutoPlaySuppressor::with_clsid_and_grace(test_clsid(), Duration::ZERO);
        let class = wide(&format!("UsbPoolAutoPlayTest-{}", Uuid::new_v4()));
        let module: windows::Win32::Foundation::HINSTANCE =
            unsafe { GetModuleHandleW(None) }.unwrap().into();
        let descriptor = WNDCLASSW {
            lpfnWndProc: Some(test_wnd_proc),
            hInstance: module,
            lpszClassName: PCWSTR(class.as_ptr()),
            ..Default::default()
        };
        assert_ne!(unsafe { RegisterClassW(&descriptor) }, 0);
        let hwnd = unsafe {
            CreateWindowExW(
                WINDOW_EX_STYLE(0),
                PCWSTR(class.as_ptr()),
                PCWSTR(class.as_ptr()),
                WS_OVERLAPPED,
                0,
                0,
                0,
                0,
                None,
                None,
                Some(module),
                None,
            )
        }
        .unwrap();

        suppressor.attach_window(hwnd).unwrap();
        let msg = unsafe { RegisterWindowMessageW(w!("QueryCancelAutoPlay")) };
        assert_ne!(msg, 0);

        let before = unsafe { SendMessageW(hwnd, msg, Some(WPARAM(0)), Some(LPARAM(0))) };
        assert_eq!(before, LRESULT(0));

        let guard = suppressor.hold();
        let during = unsafe { SendMessageW(hwnd, msg, Some(WPARAM(0)), Some(LPARAM(0))) };
        assert_eq!(during, LRESULT(1));

        drop(guard);
        let after = unsafe { SendMessageW(hwnd, msg, Some(WPARAM(0)), Some(LPARAM(0))) };
        assert_eq!(after, LRESULT(0));

        unsafe {
            let _ = DestroyWindow(hwnd);
            let _ = UnregisterClassW(PCWSTR(class.as_ptr()), Some(module));
        }
    }
}
