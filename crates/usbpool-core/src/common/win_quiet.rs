use std::{io, ptr::null_mut};

use windows_sys::Win32::System::Diagnostics::Debug::{
    GetThreadErrorMode, SetThreadErrorMode, SEM_FAILCRITICALERRORS,
};

pub(crate) struct QuietVolumes(Option<u32>);

impl QuietVolumes {
    pub(crate) fn new() -> Self {
        Self::try_new().unwrap_or(Self(None))
    }

    pub(crate) fn try_new() -> io::Result<Self> {
        let mut previous = 0;
        // Preserve the caller's flags while suppressing critical-error dialogs.
        let changed = unsafe {
            SetThreadErrorMode(GetThreadErrorMode() | SEM_FAILCRITICALERRORS, &mut previous)
        };
        if changed == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(Some(previous)))
    }
}

impl Drop for QuietVolumes {
    fn drop(&mut self) {
        if let Some(prev) = self.0 {
            unsafe { SetThreadErrorMode(prev, null_mut()) };
        }
    }
}
