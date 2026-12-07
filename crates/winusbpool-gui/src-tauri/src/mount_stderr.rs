use std::{
    ffi::c_void,
    fs::OpenOptions,
    io,
    os::windows::io::{AsRawHandle, IntoRawHandle},
};

const STD_ERROR_HANDLE: u32 = -12_i32 as u32;

#[link(name = "kernel32")]
unsafe extern "system" {
    fn GetStdHandle(kind: u32) -> *mut c_void;
    fn SetStdHandle(kind: u32, handle: *mut c_void) -> i32;
}

pub fn ensure() -> io::Result<()> {
    // WinFsp's debug feature looks up stderr even with DebugMode::none().
    // Windows-subsystem processes launched without a console may have no stderr.
    let handle = unsafe { GetStdHandle(STD_ERROR_HANDLE) };
    if !handle.is_null() && handle as isize != -1 {
        return Ok(());
    }
    let sink = OpenOptions::new().write(true).open("NUL")?;
    // Keep the handle alive for the process because WinFsp can hold a copy.
    if unsafe { SetStdHandle(STD_ERROR_HANDLE, sink.as_raw_handle()) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let _ = sink.into_raw_handle();
    Ok(())
}

#[cfg(test)]
pub fn clear_for_subprocess() {
    assert_ne!(
        unsafe { SetStdHandle(STD_ERROR_HANDLE, std::ptr::null_mut()) },
        0
    );
}
