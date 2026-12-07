use std::{
    cell::{Cell, RefCell},
    io,
    panic::{catch_unwind, AssertUnwindSafe},
    ptr::null_mut,
    sync::mpsc,
    thread::{self, JoinHandle},
};

use uuid::Uuid;
use windows_sys::Win32::{
    Foundation::{GetLastError, SetLastError, HWND, LPARAM, LRESULT, WPARAM},
    System::{LibraryLoader::GetModuleHandleW, Threading::GetCurrentThreadId},
    UI::WindowsAndMessaging::*,
};

use crate::{win::wide, Result, WinError};

const TIMER: usize = 1;
const DEBOUNCE_MS: u32 = 300;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HotplugEvent {
    Arrival,
    Removed,
    Changed,
    SystemShutdown,
}

pub struct HotplugWatcher {
    // The window handle is posted to by the owner; it is used only as an opaque ID.
    window: usize,
    thread_id: u32,
    thread: Option<JoinHandle<()>>,
}

struct State {
    pending: Cell<u8>,
    callback: RefCell<Box<dyn FnMut(HotplugEvent) + Send>>,
}

impl HotplugWatcher {
    pub fn start(on_event: impl FnMut(HotplugEvent) + Send + 'static) -> Result<Self> {
        let (tx, rx) = mpsc::sync_channel(0);
        let worker = thread::Builder::new()
            .name("usbpool-hotplug".into())
            .spawn(move || {
                let state = State {
                    pending: Cell::new(0),
                    callback: RefCell::new(Box::new(on_event)),
                };
                let window = match Window::create(&state) {
                    Ok(window) => window,
                    Err(error) => {
                        let _ = tx.send(Err(error));
                        return;
                    }
                };
                if tx
                    .send(Ok((window.handle as usize, unsafe {
                        GetCurrentThreadId()
                    })))
                    .is_err()
                {
                    return;
                }
                let mut msg = MSG::default();
                while unsafe { GetMessageW(&mut msg, null_mut(), 0, 0) } > 0 {
                    unsafe { DispatchMessageW(&msg) };
                }
            })?;
        match rx.recv() {
            Ok(Ok((window, thread_id))) => Ok(Self {
                window,
                thread_id,
                thread: Some(worker),
            }),
            result => {
                let _ = worker.join();
                Err(match result {
                    Ok(Err(error)) => error.into(),
                    _ => WinError::CommandFailed(
                        "hot-plug thread exited during initialization".into(),
                    ),
                })
            }
        }
    }
}

impl Drop for HotplugWatcher {
    fn drop(&mut self) {
        if unsafe { PostMessageW(self.window as HWND, WM_CLOSE, 0, 0) } == 0 {
            unsafe { PostThreadMessageW(self.thread_id, WM_QUIT, 0, 0) };
        }
        if let Some(worker) = self.thread.take() {
            if worker.thread().id() != thread::current().id() {
                let _ = worker.join();
            }
        }
    }
}

struct Window {
    class: Vec<u16>,
    module: windows_sys::Win32::Foundation::HINSTANCE,
    handle: HWND,
}

impl Window {
    fn create(state: &State) -> io::Result<Self> {
        let class = wide(format!("UsbPoolHotplug-{}", Uuid::new_v4()));
        let module = unsafe { GetModuleHandleW(null_mut()) };
        let descriptor = WNDCLASSW {
            lpfnWndProc: Some(window_proc),
            hInstance: module,
            lpszClassName: class.as_ptr(),
            ..Default::default()
        };
        if unsafe { RegisterClassW(&descriptor) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let mut window = Self {
            class,
            module,
            handle: null_mut(),
        };
        window.handle = unsafe {
            CreateWindowExW(
                0,
                window.class.as_ptr(),
                window.class.as_ptr(),
                WS_OVERLAPPED,
                0,
                0,
                0,
                0,
                null_mut(),
                null_mut(),
                module,
                null_mut(),
            )
        };
        if window.handle.is_null() {
            return Err(io::Error::last_os_error());
        }
        unsafe {
            SetLastError(0);
            if SetWindowLongPtrW(
                window.handle,
                GWLP_USERDATA,
                (state as *const State) as isize,
            ) == 0
                && GetLastError() != 0
            {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(window)
    }
}

impl Drop for Window {
    fn drop(&mut self) {
        unsafe {
            if !self.handle.is_null() && IsWindow(self.handle) != 0 {
                DestroyWindow(self.handle);
            }
            UnregisterClassW(self.class.as_ptr(), self.module);
        }
    }
}

unsafe extern "system" fn window_proc(
    window: HWND,
    message: u32,
    wparam: WPARAM,
    lparam: LPARAM,
) -> LRESULT {
    let state = unsafe { (GetWindowLongPtrW(window, GWLP_USERDATA) as *const State).as_ref() };
    match message {
        WM_QUERYENDSESSION => 1,
        WM_ENDSESSION => {
            if let Some(state) = state.filter(|_| wparam != 0) {
                // A callback panic must never unwind across the Win32 callback ABI.
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    (state.callback.borrow_mut())(HotplugEvent::SystemShutdown);
                }));
            }
            0
        }
        WM_DEVICECHANGE if state.is_some() => {
            let event = match wparam as u32 {
                DBT_DEVICEARRIVAL => 1,
                DBT_DEVICEREMOVECOMPLETE => 2,
                DBT_DEVNODES_CHANGED | DBT_CONFIGCHANGED => 4,
                _ => return unsafe { DefWindowProcW(window, message, wparam, lparam) },
            };
            let state = state.expect("window state");
            state.pending.set(state.pending.get() | event);
            unsafe { SetTimer(window, TIMER, DEBOUNCE_MS, None) };
            1
        }
        WM_TIMER if wparam == TIMER && state.is_some() => {
            let state = state.expect("window state");
            let Ok(mut callback) = state.callback.try_borrow_mut() else {
                return 0;
            };
            unsafe { KillTimer(window, TIMER) };
            let event = match state.pending.replace(0) {
                0 => return 0,
                1 | 5 => HotplugEvent::Arrival,
                2 | 6 => HotplugEvent::Removed,
                _ => HotplugEvent::Changed,
            };
            // A callback panic must never unwind across the Win32 callback ABI.
            let _ = catch_unwind(AssertUnwindSafe(|| callback(event)));
            0
        }
        WM_CLOSE => {
            unsafe { DestroyWindow(window) };
            0
        }
        WM_DESTROY => {
            unsafe { PostQuitMessage(0) };
            0
        }
        _ => unsafe { DefWindowProcW(window, message, wparam, lparam) },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drop_joins_the_worker_and_destroys_its_window() {
        struct SignalDrop(mpsc::Sender<()>);
        impl Drop for SignalDrop {
            fn drop(&mut self) {
                let _ = self.0.send(());
            }
        }

        let (drop_tx, drop_rx) = mpsc::channel();
        let signal = SignalDrop(drop_tx);
        let watcher = HotplugWatcher::start(move |_| {
            let _keep_signal_alive = &signal;
        })
        .unwrap();
        let hwnd = watcher.window as HWND;
        assert_ne!(unsafe { IsWindow(hwnd) }, 0);
        drop(watcher);
        assert_eq!(drop_rx.try_recv(), Ok(()));
        assert_eq!(unsafe { IsWindow(hwnd) }, 0);
    }

    #[test]
    fn device_events_are_coalesced_until_the_timer_fires() {
        let (tx, rx) = mpsc::channel();
        let state = State {
            pending: Cell::new(0),
            callback: RefCell::new(Box::new(move |event| tx.send(event).unwrap())),
        };
        let window = Window::create(&state).unwrap();
        // Simulate dispatch at the window-procedure boundary. No hardware event is sent.
        for kind in [DBT_DEVICEARRIVAL, DBT_DEVNODES_CHANGED, DBT_DEVICEARRIVAL] {
            unsafe { window_proc(window.handle, WM_DEVICECHANGE, kind as usize, 0) };
        }
        assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Empty));
        unsafe { window_proc(window.handle, WM_TIMER, TIMER, 0) };
        assert_eq!(rx.try_recv(), Ok(HotplugEvent::Arrival));
        assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Empty));
    }

    #[test]
    fn query_end_session_is_accepted() {
        let state = State {
            pending: Cell::new(0),
            callback: RefCell::new(Box::new(|_| {})),
        };
        let window = Window::create(&state).unwrap();

        assert_eq!(
            unsafe { window_proc(window.handle, WM_QUERYENDSESSION, 0, 0) },
            1
        );
    }

    #[test]
    fn end_session_notifies_only_when_shutdown_is_confirmed_and_does_not_use_a_timer() {
        let (tx, rx) = mpsc::channel();
        let state = State {
            pending: Cell::new(0),
            callback: RefCell::new(Box::new(move |event| tx.send(event).unwrap())),
        };
        let window = Window::create(&state).unwrap();

        assert_eq!(
            unsafe { window_proc(window.handle, WM_ENDSESSION, 0, 0) },
            0
        );
        assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Empty));

        assert_eq!(
            unsafe { window_proc(window.handle, WM_ENDSESSION, 1, 0) },
            0
        );
        assert_eq!(rx.try_recv(), Ok(HotplugEvent::SystemShutdown));
        assert_eq!(unsafe { KillTimer(window.handle, TIMER) }, 0);
    }
}
