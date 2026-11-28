use std::{
    ffi::OsString,
    io,
    os::windows::ffi::{OsStrExt, OsStringExt},
    path::Path,
    ptr::{null, null_mut},
};

use windows_sys::Win32::{Foundation::ERROR_FILE_NOT_FOUND, System::Registry::*};

use crate::{win::wide, Result, WinError};

const KEY: &str = r"Software\Microsoft\Windows\CurrentVersion\Run";
const VALUE: &str = "WinUsbPool";

pub fn read_startup() -> Result<Option<OsString>> {
    let key = wide(KEY);
    let value = wide(VALUE);
    let mut size = 0;
    let result = unsafe {
        RegGetValueW(
            HKEY_CURRENT_USER,
            key.as_ptr(),
            value.as_ptr(),
            RRF_RT_REG_SZ,
            null_mut(),
            null_mut(),
            &mut size,
        )
    };
    if result == ERROR_FILE_NOT_FOUND {
        return Ok(None);
    }
    check(result)?;
    let mut data = vec![0u16; (size as usize).div_ceil(2)];
    let result = unsafe {
        RegGetValueW(
            HKEY_CURRENT_USER,
            key.as_ptr(),
            value.as_ptr(),
            RRF_RT_REG_SZ,
            null_mut(),
            data.as_mut_ptr().cast(),
            &mut size,
        )
    };
    if result == ERROR_FILE_NOT_FOUND {
        return Ok(None);
    }
    check(result)?;
    let data = &data[..size as usize / 2];
    Ok(Some(OsString::from_wide(
        data.strip_suffix(&[0]).unwrap_or(data),
    )))
}

pub fn set_startup(exe: &Path) -> Result<()> {
    let command = startup_command(exe)?;
    let command = wide(command);
    let key = wide(KEY);
    let value = wide(VALUE);
    let mut handle = null_mut();
    check(unsafe {
        RegCreateKeyExW(
            HKEY_CURRENT_USER,
            key.as_ptr(),
            0,
            null(),
            REG_OPTION_NON_VOLATILE,
            KEY_SET_VALUE,
            null(),
            &mut handle,
            null_mut(),
        )
    })?;
    let result = unsafe {
        RegSetValueExW(
            handle,
            value.as_ptr(),
            0,
            REG_SZ,
            command.as_ptr().cast(),
            (command.len() * 2) as u32,
        )
    };
    unsafe { RegCloseKey(handle) };
    check(result)?;
    Ok(())
}

pub fn remove_startup() -> Result<()> {
    let result =
        unsafe { RegDeleteKeyValueW(HKEY_CURRENT_USER, wide(KEY).as_ptr(), wide(VALUE).as_ptr()) };
    if result != ERROR_FILE_NOT_FOUND {
        check(result)?;
    }
    Ok(())
}

fn startup_command(exe: &Path) -> Result<OsString> {
    let exe = std::path::absolute(exe)?;
    if exe
        .as_os_str()
        .encode_wide()
        .any(|ch| ch == 0 || ch == u16::from(b'"'))
    {
        return Err(WinError::InvalidInput(
            "invalid startup executable path".into(),
        ));
    }
    let mut command = OsString::from("\"");
    command.push(exe);
    command.push("\" --minimized");
    Ok(command)
}

fn check(result: u32) -> io::Result<()> {
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::from_raw_os_error(result as i32))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_command_quotes_the_executable_path() {
        let exe = Path::new(r"C:\USB Apps\한글\WinUsbPool.exe");
        assert_eq!(
            startup_command(exe).unwrap(),
            r#""C:\USB Apps\한글\WinUsbPool.exe" --minimized"#
        );
    }
}
