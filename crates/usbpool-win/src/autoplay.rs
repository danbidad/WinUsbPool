use std::{
    io,
    ptr::{null, null_mut},
};

use windows_sys::Win32::{
    Foundation::ERROR_SUCCESS,
    System::Registry::{
        RegCloseKey, RegCreateKeyExW, RegGetValueW, RegSetValueExW, HKEY_LOCAL_MACHINE,
        KEY_SET_VALUE, KEY_WOW64_64KEY, REG_OPTION_NON_VOLATILE, REG_SZ, RRF_RT_REG_SZ,
    },
};

use crate::{win::wide, Result};

/// Stable CLSID for WinUsbPool's `IQueryCancelAutoPlay` COM object.
/// Windows requires the value name under `CancelAutoplay\CLSID` without braces.
pub const CANCEL_AUTOPLAY_CLSID_STR: &str = "a7c4d1b2-9e53-4f86-b2c1-3d8e5f9a6042";

/// Binary fields matching [`CANCEL_AUTOPLAY_CLSID_STR`].
pub const CANCEL_AUTOPLAY_CLSID_FIELDS: (u32, u16, u16, [u8; 8]) = (
    0xa7c4_d1b2,
    0x9e53,
    0x4f86,
    [0xb2, 0xc1, 0x3d, 0x8e, 0x5f, 0x9a, 0x60, 0x42],
);

pub const CANCEL_AUTOPLAY_REG_KEY: &str =
    r"SOFTWARE\Microsoft\Windows\CurrentVersion\Explorer\AutoplayHandlers\CancelAutoplay\CLSID";

/// Ensures WinUsbPool's `IQueryCancelAutoPlay` CLSID is allow-listed in HKLM so
/// Windows Shell queries our Running Object Table handler even when the GUI is
/// not in the foreground.
pub fn ensure_cancel_autoplay_clsid_registered() -> Result<()> {
    let key = wide(CANCEL_AUTOPLAY_REG_KEY);
    let value = wide(CANCEL_AUTOPLAY_CLSID_STR);

    // Avoid requesting write access if the installer or a prior elevated run already registered it.
    let mut size = 0u32;
    let existing = unsafe {
        RegGetValueW(
            HKEY_LOCAL_MACHINE,
            key.as_ptr(),
            value.as_ptr(),
            RRF_RT_REG_SZ,
            null_mut(),
            null_mut(),
            &mut size,
        )
    };
    if existing == ERROR_SUCCESS {
        return Ok(());
    }

    let mut handle = null_mut();
    check(unsafe {
        RegCreateKeyExW(
            HKEY_LOCAL_MACHINE,
            key.as_ptr(),
            0,
            null(),
            REG_OPTION_NON_VOLATILE,
            KEY_SET_VALUE | KEY_WOW64_64KEY,
            null(),
            &mut handle,
            null_mut(),
        )
    })?;
    let empty = [0u16];
    let result = unsafe {
        RegSetValueExW(
            handle,
            value.as_ptr(),
            0,
            REG_SZ,
            empty.as_ptr().cast(),
            (empty.len() * 2) as u32,
        )
    };
    unsafe { RegCloseKey(handle) };
    check(result)?;
    Ok(())
}

fn check(code: u32) -> Result<()> {
    if code == ERROR_SUCCESS {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(code as i32).into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clsid_string_matches_binary_fields_without_braces() {
        let (d1, d2, d3, d4) = CANCEL_AUTOPLAY_CLSID_FIELDS;
        let formatted = format!(
            "{d1:08x}-{d2:04x}-{d3:04x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
            d4[0], d4[1], d4[2], d4[3], d4[4], d4[5], d4[6], d4[7]
        );
        assert_eq!(formatted, CANCEL_AUTOPLAY_CLSID_STR);
        assert!(!CANCEL_AUTOPLAY_CLSID_STR.contains(['{', '}']));
    }
}
