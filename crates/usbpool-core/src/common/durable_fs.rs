use super::model::remove_if_present;
use crate::config::APP_DATA_DIR;
use crate::{PoolError, Result};
#[cfg(unix)]
use std::fs::File;
use std::{
    fs::{self, OpenOptions},
    io::{self, ErrorKind, Write},
    path::{Component, Path, PathBuf},
};

pub(crate) fn write_atomic(path: &Path, data: &[u8], replace: bool) -> io::Result<()> {
    let parent = path.parent().unwrap();
    fs::create_dir_all(parent)?;
    if !replace && path.try_exists()? {
        return Err(ErrorKind::AlreadyExists.into());
    }
    let mut temp = path.as_os_str().to_os_string();
    temp.push(".tmp");
    let temp = PathBuf::from(temp);
    remove_if_present(&temp)?;
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)?;
        file.write_all(data)?;
        file.sync_all()?;
        drop(file);
        rename_durable(&temp, path, replace)?;
        sync_atomic_parents(path)
    })();
    if result.is_err() {
        let _ = remove_if_present(&temp);
    }
    result
}

fn sync_atomic_parents(path: &Path) -> io::Result<()> {
    let parent = path.parent().unwrap();
    sync_parent(path)?;
    sync_parent(parent)?;
    if let Some(grandparent) = parent.parent().filter(|p| p.parent().is_some()) {
        sync_parent(grandparent)?;
    }
    Ok(())
}

#[cfg(unix)]
pub(crate) fn sync_parent(path: &Path) -> io::Result<()> {
    File::open(path.parent().unwrap())?.sync_all()
}

#[cfg(windows)]
pub(crate) fn sync_parent(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(unix)]
pub(crate) fn rename_durable(from: &Path, to: &Path, _replace: bool) -> io::Result<()> {
    fs::rename(from, to)
}

#[cfg(windows)]
pub(crate) fn rename_durable(from: &Path, to: &Path, replace: bool) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use std::{thread, time::Duration};
    use windows_sys::Win32::Foundation::{ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION};
    use windows_sys::Win32::Storage::FileSystem::{
        MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
    };
    let from: Vec<_> = from.as_os_str().encode_wide().chain([0]).collect();
    let to: Vec<_> = to.as_os_str().encode_wide().chain([0]).collect();
    let flags = MOVEFILE_WRITE_THROUGH
        | if replace {
            MOVEFILE_REPLACE_EXISTING
        } else {
            0
        };
    let mut delays_ms = [10, 25, 50, 100, 150, 200].into_iter();
    loop {
        // Both path buffers are NUL-terminated and remain valid for the call.
        if unsafe { MoveFileExW(from.as_ptr(), to.as_ptr(), flags) } != 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if !matches!(
            err.raw_os_error().map(|code| code as u32),
            Some(ERROR_ACCESS_DENIED | ERROR_SHARING_VIOLATION)
        ) {
            return Err(err);
        }
        let Some(delay_ms) = delays_ms.next() else {
            return Err(err);
        };
        thread::sleep(Duration::from_millis(delay_ms));
    }
}

pub(crate) fn reserved(total: u64, percent: u8) -> u64 {
    (u128::from(total) * u128::from(percent) / 100) as u64
}

#[cfg(windows)]
pub(crate) fn disk_space(path: &Path) -> std::io::Result<(u64, u64)> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

    let wide: Vec<_> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let (mut total, mut free) = (0, 0);
    // The path is NUL-terminated and the output pointers are valid for this call.
    if unsafe { GetDiskFreeSpaceExW(wide.as_ptr(), &mut free, &mut total, std::ptr::null_mut()) }
        == 0
    {
        return Err(std::io::Error::last_os_error());
    }
    Ok((total, free))
}

#[cfg(unix)]
pub(crate) fn disk_space(path: &Path) -> std::io::Result<(u64, u64)> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let path = CString::new(path.as_os_str().as_bytes())?;
    let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // statvfs initializes the output struct on success.
    if unsafe { libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let stats = unsafe { stats.assume_init() };
    let block = stats.f_frsize as u128;
    let bytes = |count: u128| (count * block).min(u64::MAX as u128) as u64;
    Ok((bytes(stats.f_blocks as u128), bytes(stats.f_bavail as u128)))
}
pub(crate) fn default_meta_dir(pool_id: &str) -> PathBuf {
    #[cfg(windows)]
    if let Some(local) = std::env::var_os("LOCALAPPDATA").filter(|value| !value.is_empty()) {
        return PathBuf::from(local)
            .join(APP_DATA_DIR)
            .join("pools")
            .join(pool_id);
    }
    std::env::temp_dir().join(APP_DATA_DIR).join(pool_id)
}

pub(crate) fn same_member_root(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    {
        fn normalized(path: &Path) -> String {
            path.to_string_lossy()
                .replace('/', "\\")
                .trim_end_matches('\\')
                .to_lowercase()
        }
        normalized(a) == normalized(b)
    }
    #[cfg(not(windows))]
    {
        a == b
    }
}

pub(crate) fn canonicalize(path: &Path) -> std::io::Result<PathBuf> {
    let result = fs::canonicalize(path);
    #[cfg(windows)]
    if result
        .as_ref()
        .is_err_and(|err| err.raw_os_error() == Some(3))
    {
        use std::ffi::OsString;
        use std::os::windows::{ffi::OsStringExt, fs::OpenOptionsExt, io::AsRawHandle};
        use windows_sys::Win32::Storage::FileSystem::{
            GetFinalPathNameByHandleW, FILE_FLAG_BACKUP_SEMANTICS, VOLUME_NAME_GUID,
        };

        let file = fs::OpenOptions::new()
            .access_mode(0)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)?;
        let mut buffer = vec![0u16; 260];
        loop {
            // The open handle and buffer are valid for the full call.
            let len = unsafe {
                GetFinalPathNameByHandleW(
                    file.as_raw_handle(),
                    buffer.as_mut_ptr(),
                    buffer.len() as u32,
                    VOLUME_NAME_GUID,
                )
            } as usize;
            if len == 0 {
                return Err(std::io::Error::last_os_error());
            }
            if len < buffer.len() {
                return Ok(PathBuf::from(OsString::from_wide(&buffer[..len])));
            }
            buffer.resize(len + 1, 0);
        }
    }
    result
}

pub(crate) fn absolute_directory_path(path: &Path) -> std::io::Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    let mut normalized = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            component => normalized.push(component.as_os_str()),
        }
    }
    Ok(normalized)
}

pub(crate) fn prospective_canonical_path(path: &Path) -> Result<PathBuf> {
    let absolute = absolute_directory_path(path)?;
    for ancestor in absolute.ancestors() {
        match fs::symlink_metadata(ancestor) {
            Ok(_) => {
                let resolved = canonicalize(ancestor)?;
                if !fs::metadata(&resolved)?.is_dir() {
                    return Err(std::io::Error::from(std::io::ErrorKind::NotADirectory).into());
                }
                let suffix = absolute
                    .strip_prefix(ancestor)
                    .map_err(|_| PoolError::InvalidPath)?;
                return Ok(resolved.join(suffix));
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    Err(PoolError::InvalidPath)
}

pub(crate) fn check_meta_dir_overlap(candidate: &Path, roots: &[PathBuf]) -> Result<()> {
    if roots.iter().any(|root| paths_overlap(candidate, root)) {
        return Err(PoolError::InvalidConfig(
            "metadata directory cannot overlap a member path".into(),
        ));
    }
    Ok(())
}

fn paths_overlap(a: &Path, b: &Path) -> bool {
    if a.starts_with(b) || b.starts_with(a) {
        return true;
    }
    #[cfg(windows)]
    {
        // Missing components retain the caller's casing until they are created.
        a.ancestors().any(|parent| same_member_root(parent, b))
            || b.ancestors().any(|parent| same_member_root(parent, a))
    }
    #[cfg(not(windows))]
    false
}

pub(crate) fn member_path_io(path: &Path, source: std::io::Error) -> PoolError {
    PoolError::Io(std::io::Error::new(
        source.kind(),
        format!("{}: {source}", path.display()),
    ))
}

pub(crate) fn collect_member_paths(
    roots: &[PathBuf],
    resolve: impl Fn(usize, &Path) -> Result<PathBuf>,
) -> Result<Vec<PathBuf>> {
    let mut resolved = Vec::with_capacity(roots.len());
    for (idx, root) in roots.iter().enumerate() {
        let root = resolve(idx, root)?;
        if resolved
            .iter()
            .any(|other: &PathBuf| paths_overlap(&root, other))
        {
            return Err(PoolError::InvalidConfig(
                "member roots must be distinct and cannot be nested".into(),
            ));
        }
        resolved.push(root);
    }
    Ok(resolved)
}

#[cfg(windows)]
pub(crate) fn protect_directory(path: &Path) {
    use std::{
        ffi::c_void,
        os::windows::ffi::OsStrExt,
        ptr::{null, null_mut},
    };
    use windows_sys::Win32::{
        Foundation::{CloseHandle, HANDLE, INVALID_HANDLE_VALUE},
        Storage::FileSystem::{
            GetFileAttributesW, SetFileAttributesW, FILE_ATTRIBUTE_COMPRESSED,
            FILE_ATTRIBUTE_HIDDEN, FILE_ATTRIBUTE_NOT_CONTENT_INDEXED,
            FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
            FILE_READ_DATA, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_WRITE_DATA,
            INVALID_FILE_ATTRIBUTES, OPEN_EXISTING,
        },
        System::{Ioctl::FSCTL_SET_COMPRESSION, IO::DeviceIoControl},
    };

    // windows-sys gates CreateFileW on Win32_Security. This call uses null security attributes.
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CreateFileW(
            path: *const u16,
            access: u32,
            share_mode: u32,
            security_attributes: *const c_void,
            disposition: u32,
            flags: u32,
            template: HANDLE,
        ) -> HANDLE;
    }

    const COMPRESSION_FORMAT_NONE: u16 = 0;

    let mut flags = FILE_ATTRIBUTE_NOT_CONTENT_INDEXED;
    if path
        .file_name()
        .is_some_and(|name| name.eq_ignore_ascii_case(".usbpool"))
    {
        flags |= FILE_ATTRIBUTE_HIDDEN;
    }
    let path: Vec<_> = path.as_os_str().encode_wide().chain([0]).collect();
    // The path is NUL-terminated and remains valid for the Windows calls.
    unsafe {
        let current = GetFileAttributesW(path.as_ptr());
        if current == INVALID_FILE_ATTRIBUTES {
            return;
        }
        if current & flags != flags {
            SetFileAttributesW(path.as_ptr(), current | flags);
        }
        if current & FILE_ATTRIBUTE_REPARSE_POINT == 0 && current & FILE_ATTRIBUTE_COMPRESSED != 0 {
            let handle = CreateFileW(
                path.as_ptr(),
                FILE_READ_DATA | FILE_WRITE_DATA,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            );
            if handle != INVALID_HANDLE_VALUE {
                let mut bytes_returned = 0;
                DeviceIoControl(
                    handle,
                    FSCTL_SET_COMPRESSION,
                    (&COMPRESSION_FORMAT_NONE as *const u16).cast(),
                    size_of::<u16>() as u32,
                    null_mut(),
                    0,
                    &mut bytes_returned,
                    null_mut(),
                );
                CloseHandle(handle);
            }
        }
    }
}

#[cfg(not(windows))]
pub(crate) fn protect_directory(_: &Path) {}

#[cfg(all(test, windows))]
mod tests {
    use super::*;
    use std::os::windows::fs::OpenOptionsExt;
    use std::{
        thread,
        time::{Duration, Instant},
    };

    #[test]
    fn rename_durable_retries_until_child_file_is_unlocked() {
        let temp = tempfile::tempdir().unwrap();
        let from = temp.path().join("from");
        let to = temp.path().join("to");
        fs::create_dir(&from).unwrap();
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .share_mode(0)
            .open(from.join("child"))
            .unwrap();
        let err = fs::rename(&from, &to).unwrap_err();
        assert!(matches!(err.raw_os_error(), Some(5 | 32)), "{err}");

        let unlock = thread::spawn(move || {
            thread::sleep(Duration::from_millis(80));
            drop(file);
        });
        let result = rename_durable(&from, &to, false);
        unlock.join().unwrap();

        result.unwrap();
        assert!(!from.exists());
        assert!(to.join("child").is_file());
    }

    #[test]
    fn rename_durable_returns_lock_error_after_retry_limit() {
        let temp = tempfile::tempdir().unwrap();
        let from = temp.path().join("from");
        let to = temp.path().join("to");
        fs::create_dir(&from).unwrap();
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .share_mode(0)
            .open(from.join("child"))
            .unwrap();

        let start = Instant::now();
        let err = rename_durable(&from, &to, false).unwrap_err();
        assert!(start.elapsed() >= Duration::from_millis(535));
        assert!(matches!(err.raw_os_error(), Some(5 | 32)), "{err}");
        drop(file);
        assert!(from.join("child").is_file());
        assert!(!to.exists());
    }
}
