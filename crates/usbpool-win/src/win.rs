use std::{
    ffi::{OsStr, OsString},
    fs, io,
    os::windows::{
        ffi::{OsStrExt, OsStringExt},
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::Command,
    ptr::null_mut,
};

use windows_sys::Win32::{
    Foundation::{CloseHandle, HANDLE},
    Storage::FileSystem::{
        GetFileAttributesW, SetFileAttributesW, FILE_ATTRIBUTE_NOT_CONTENT_INDEXED,
        INVALID_FILE_ATTRIBUTES,
    },
    System::{
        Diagnostics::Debug::{GetThreadErrorMode, SetThreadErrorMode, SEM_FAILCRITICALERRORS},
        SystemInformation::GetSystemDirectoryW,
        Threading::CREATE_NO_WINDOW,
    },
};

use crate::{Result, WinError};

pub(crate) fn wide(value: impl AsRef<OsStr>) -> Vec<u16> {
    value.as_ref().encode_wide().chain([0]).collect()
}

pub(crate) fn from_wide(buf: &[u16]) -> OsString {
    OsString::from_wide(buf.split(|&ch| ch == 0).next().unwrap_or_default())
}

pub(crate) fn path_with_slash(path: &Path) -> OsString {
    let mut name = path.as_os_str().to_owned();
    if !name
        .encode_wide()
        .last()
        .is_some_and(|ch| ch == b'\\' as u16)
    {
        name.push("\\");
    }
    name
}

pub(crate) fn existing_ancestor(path: &Path) -> Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    for ancestor in absolute.ancestors() {
        match fs::metadata(ancestor) {
            Ok(_) => return Ok(ancestor.to_owned()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Err(io::Error::from(io::ErrorKind::NotFound).into())
}

pub(crate) fn ok(result: i32) -> io::Result<()> {
    if result == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

pub(crate) struct Handle(pub HANDLE);
impl Drop for Handle {
    fn drop(&mut self) {
        unsafe { CloseHandle(self.0) };
    }
}

pub(crate) struct QuietVolumes(u32);
impl QuietVolumes {
    pub fn new() -> Result<Self> {
        let mut previous = 0;
        unsafe {
            ok(SetThreadErrorMode(
                GetThreadErrorMode() | SEM_FAILCRITICALERRORS,
                &mut previous,
            ))?;
        }
        Ok(Self(previous))
    }
}
impl Drop for QuietVolumes {
    fn drop(&mut self) {
        unsafe { SetThreadErrorMode(self.0, null_mut()) };
    }
}

pub(crate) fn attributes(path: &Path) -> io::Result<u32> {
    let flags = unsafe { GetFileAttributesW(wide(path).as_ptr()) };
    if flags == INVALID_FILE_ATTRIBUTES {
        Err(io::Error::last_os_error())
    } else {
        Ok(flags)
    }
}

pub(crate) fn set_not_indexed(path: &Path) -> Result<()> {
    let flags = attributes(path)?;
    if flags & FILE_ATTRIBUTE_NOT_CONTENT_INDEXED == 0 {
        ok(unsafe {
            SetFileAttributesW(
                wide(path).as_ptr(),
                flags | FILE_ATTRIBUTE_NOT_CONTENT_INDEXED,
            )
        })?;
        if attributes(path)? & FILE_ATTRIBUTE_NOT_CONTENT_INDEXED == 0 {
            return Err(WinError::CommandFailed(format!(
                "the filesystem did not retain the indexing attribute for {}",
                path.display()
            )));
        }
    }
    Ok(())
}

pub(crate) fn powershell(script: &str, envs: &[(&str, &OsStr)]) -> Result<String> {
    let mut dir = [0; 32768];
    let len = unsafe { GetSystemDirectoryW(dir.as_mut_ptr(), dir.len() as u32) } as usize;
    if len == 0 || len >= dir.len() {
        return Err(io::Error::last_os_error().into());
    }
    let dir = PathBuf::from(from_wide(&dir));
    let ps = dir.join(r"WindowsPowerShell\v1.0");
    let output = Command::new(ps.join("powershell.exe"))
        .current_dir(dir)
        .env("PSModulePath", ps.join("Modules"))
        .envs(envs.iter().copied())
        .creation_flags(CREATE_NO_WINDOW)
        .args(["-NoProfile", "-NonInteractive", "-Command"])
        .arg(format!("$ErrorActionPreference = 'Stop'; [Console]::OutputEncoding = [Text.UTF8Encoding]::new($false); {script}"))
        .output()?;
    if !output.status.success() {
        return Err(WinError::CommandFailed(format!(
            "PowerShell {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}
