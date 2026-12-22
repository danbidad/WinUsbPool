use std::{
    cell::Cell,
    ffi::{OsStr, OsString},
    fs,
    io::{self, BufRead, BufReader, Read},
    os::windows::{
        ffi::{OsStrExt, OsStringExt},
        io::AsRawHandle,
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{Command, Stdio},
    ptr::{null, null_mut},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use windows_sys::Win32::{
    Foundation::{
        CloseHandle, ERROR_ACCESS_DENIED, ERROR_FILE_NOT_FOUND, ERROR_INVALID_DRIVE,
        ERROR_INVALID_FUNCTION, ERROR_NOT_SUPPORTED, ERROR_NO_MORE_FILES, ERROR_PATH_NOT_FOUND,
        GENERIC_WRITE, HANDLE, INVALID_HANDLE_VALUE,
    },
    Storage::FileSystem::{
        CreateFileW, FindClose, FindFirstFileW, FindNextFileW, FlushFileBuffers,
        GetDiskFreeSpaceExW, GetDriveTypeW, GetFileAttributesW, GetVolumeInformationW,
        SetFileAttributesW, FILE_ATTRIBUTE_COMPRESSED, FILE_ATTRIBUTE_DIRECTORY,
        FILE_ATTRIBUTE_NORMAL, FILE_ATTRIBUTE_NOT_CONTENT_INDEXED, FILE_ATTRIBUTE_READONLY,
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_READ_DATA, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_WRITE_DATA,
        INVALID_FILE_ATTRIBUTES, OPEN_EXISTING, WIN32_FIND_DATAW,
    },
    System::{
        Diagnostics::Debug::{GetThreadErrorMode, SetThreadErrorMode, SEM_FAILCRITICALERRORS},
        Ioctl::{FSCTL_SET_COMPRESSION, FSCTL_SET_SPARSE},
        SystemInformation::GetSystemDirectoryW,
        Threading::CREATE_NO_WINDOW,
        WindowsProgramming::DRIVE_REMOTE,
        IO::DeviceIoControl,
    },
};

use crate::{
    admin::is_elevated,
    volumes::{containing_volume_root, mount_point_volume_guid},
    Result, WinError,
};

pub(crate) fn wide(value: impl AsRef<OsStr>) -> Vec<u16> {
    value.as_ref().encode_wide().chain([0]).collect()
}

/// Free bytes available to the current caller on the volume containing this path.
pub fn disk_free_space_bytes(path: &Path) -> io::Result<u64> {
    let mut caller_free_bytes = 0;
    let path = wide(path);
    ok(unsafe {
        GetDiskFreeSpaceExW(
            path.as_ptr(),
            &mut caller_free_bytes,
            null_mut(),
            null_mut(),
        )
    })?;
    Ok(caller_free_bytes)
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

/// Set the sparse attribute on an open file using the caller's existing handle.
pub fn set_file_sparse(file: &fs::File) -> Result<()> {
    let mut bytes_returned = 0;
    ok(unsafe {
        DeviceIoControl(
            file.as_raw_handle(),
            FSCTL_SET_SPARSE,
            null(),
            0,
            null_mut(),
            0,
            &mut bytes_returned,
            null_mut(),
        )
    })?;
    Ok(())
}

/// Flush a local volume. A false result allows the caller to sync individual files.
pub fn flush_volume_buffers(path_in_volume: &Path) -> Result<bool> {
    if !is_elevated() {
        return Ok(false);
    }
    let _quiet = QuietVolumes::new()?;
    let root = match containing_volume_root(path_in_volume) {
        Ok(root) => root,
        Err(error) => return unavailable_volume_flush(error),
    };
    let root = path_with_slash(Path::new(&root));
    if unsafe { GetDriveTypeW(wide(&root).as_ptr()) } == DRIVE_REMOTE {
        return Ok(false);
    }
    let guid = match mount_point_volume_guid(Path::new(&root)) {
        Ok(guid) => guid,
        Err(error) => return unavailable_volume_flush(error),
    };
    let volume = guid
        .strip_prefix(r"\\?\")
        .and_then(|name| name.strip_suffix('\\'))
        .ok_or_else(|| WinError::CommandFailed("unexpected volume GUID path".into()))?;
    let device = wide(format!(r"\\.\{volume}"));
    let handle = unsafe {
        CreateFileW(
            device.as_ptr(),
            GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            null(),
            OPEN_EXISTING,
            0,
            null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return volume_flush_result(Err(io::Error::last_os_error()));
    }
    let handle = Handle(handle);
    volume_flush_result(ok(unsafe { FlushFileBuffers(handle.0) }))
}

fn unavailable_volume_flush(error: WinError) -> Result<bool> {
    match error {
        WinError::Io(ref error)
            if matches!(
                error.raw_os_error().map(|code| code as u32),
                Some(
                    ERROR_FILE_NOT_FOUND
                        | ERROR_INVALID_DRIVE
                        | ERROR_INVALID_FUNCTION
                        | ERROR_PATH_NOT_FOUND
                        | ERROR_NOT_SUPPORTED
                )
            ) =>
        {
            Ok(false)
        }
        WinError::Io(error) => volume_flush_result(Err(error)),
        error => Err(error),
    }
}

fn volume_flush_result(result: io::Result<()>) -> Result<bool> {
    match result {
        Ok(()) => Ok(true),
        Err(error) if error.raw_os_error() == Some(ERROR_ACCESS_DENIED as i32) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// Return the Windows filesystem name for the volume containing the path.
pub fn volume_filesystem_name(path: &Path) -> Result<String> {
    let _quiet = QuietVolumes::new()?;
    let root = containing_volume_root(path)?;
    let mut filesystem = [0u16; 64];
    ok(unsafe {
        GetVolumeInformationW(
            wide(path_with_slash(Path::new(&root))).as_ptr(),
            null_mut(),
            0,
            null_mut(),
            null_mut(),
            null_mut(),
            filesystem.as_mut_ptr(),
            filesystem.len() as u32,
        )
    })?;
    Ok(from_wide(&filesystem).to_string_lossy().into_owned())
}

#[cfg(test)]
#[path = "../tests/phase3b/ntfs_helpers.rs"]
mod ntfs_helpers_tests;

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

const COMPRESSION_FORMAT_NONE: u16 = 0;

fn visit_directory_entries(
    directory: &Path,
    mut visit: impl FnMut(PathBuf, u32) -> bool,
) -> io::Result<bool> {
    struct FindHandle(HANDLE);
    impl Drop for FindHandle {
        fn drop(&mut self) {
            unsafe { FindClose(self.0) };
        }
    }

    let mut entry: WIN32_FIND_DATAW = unsafe { std::mem::zeroed() };
    let pattern = wide(directory.join("*"));
    let handle = unsafe { FindFirstFileW(pattern.as_ptr(), &mut entry) };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    let handle = FindHandle(handle);
    loop {
        let flags = entry.dwFileAttributes;
        if flags & FILE_ATTRIBUTE_REPARSE_POINT == 0 {
            let name = from_wide(&entry.cFileName);
            if name != "." && name != ".." && visit(directory.join(name), flags) {
                return Ok(true);
            }
        }
        if unsafe { FindNextFileW(handle.0, &mut entry) } == 0 {
            let error = io::Error::last_os_error();
            return if error.raw_os_error() == Some(ERROR_NO_MORE_FILES as i32) {
                Ok(false)
            } else {
                Err(error)
            };
        }
    }
}

pub(crate) fn is_ntfs_compressed(root: &Path) -> io::Result<bool> {
    let flags = attributes(root)?;
    if flags & FILE_ATTRIBUTE_COMPRESSED != 0 {
        return Ok(true);
    }
    if flags & FILE_ATTRIBUTE_DIRECTORY == 0 || flags & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Ok(false);
    }

    let mut directories = vec![root.to_owned()];
    while let Some(directory) = directories.pop() {
        // Recheck before opening a directory that may have changed since enumeration.
        match attributes(&directory) {
            Ok(flags) if flags & FILE_ATTRIBUTE_REPARSE_POINT != 0 => continue,
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        }
        match visit_directory_entries(&directory, |path, flags| {
            if flags & FILE_ATTRIBUTE_COMPRESSED != 0 {
                return true;
            }
            if flags & FILE_ATTRIBUTE_DIRECTORY != 0 {
                directories.push(path);
            }
            false
        }) {
            Ok(true) => return Ok(true),
            Ok(false) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(false)
}

struct RestoreReadonly<'a>(&'a Path);

impl Drop for RestoreReadonly<'_> {
    fn drop(&mut self) {
        if let Ok(flags) = attributes(self.0) {
            if flags & FILE_ATTRIBUTE_REPARSE_POINT == 0 {
                unsafe {
                    SetFileAttributesW(
                        wide(self.0).as_ptr(),
                        (flags & !FILE_ATTRIBUTE_NORMAL) | FILE_ATTRIBUTE_READONLY,
                    )
                };
            }
        }
    }
}

pub(crate) fn clear_ntfs_compression_entry(path: &Path) -> Result<()> {
    let flags = attributes(path)?;
    if flags & FILE_ATTRIBUTE_REPARSE_POINT != 0 || flags & FILE_ATTRIBUTE_COMPRESSED == 0 {
        return Ok(());
    }

    let name = wide(path);
    let readonly = flags & FILE_ATTRIBUTE_DIRECTORY == 0 && flags & FILE_ATTRIBUTE_READONLY != 0;
    let restore_readonly = if readonly {
        let writable_flags = flags & !(FILE_ATTRIBUTE_READONLY | FILE_ATTRIBUTE_COMPRESSED);
        let writable_flags = if writable_flags == 0 {
            FILE_ATTRIBUTE_NORMAL
        } else {
            writable_flags
        };
        ok(unsafe { SetFileAttributesW(name.as_ptr(), writable_flags) })?;
        Some(RestoreReadonly(path))
    } else {
        None
    };
    let handle = unsafe {
        CreateFileW(
            name.as_ptr(),
            FILE_READ_DATA | FILE_WRITE_DATA,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error().into());
    }
    let handle = Handle(handle);
    let mut bytes_returned = 0;
    let result = ok(unsafe {
        DeviceIoControl(
            handle.0,
            FSCTL_SET_COMPRESSION,
            (&COMPRESSION_FORMAT_NONE as *const u16).cast(),
            size_of::<u16>() as u32,
            null_mut(),
            0,
            &mut bytes_returned,
            null_mut(),
        )
    });
    drop(handle);
    drop(restore_readonly);

    if let Err(error) = result {
        match error.raw_os_error().map(|code| code as u32) {
            Some(ERROR_INVALID_FUNCTION | ERROR_NOT_SUPPORTED)
                if attributes(path)? & FILE_ATTRIBUTE_COMPRESSED == 0 => {}
            _ => return Err(error.into()),
        }
    }
    let flags = attributes(path)?;
    if readonly && flags & FILE_ATTRIBUTE_READONLY == 0 {
        return Err(WinError::CommandFailed(
            "the filesystem did not restore the read-only attribute".into(),
        ));
    }
    if flags & FILE_ATTRIBUTE_COMPRESSED != 0 {
        return Err(WinError::CommandFailed(
            "the filesystem did not clear the NTFS compression attribute".into(),
        ));
    }
    Ok(())
}

pub(crate) fn clear_ntfs_compression(root: &Path) -> Result<()> {
    let mut first_error = None;
    let mut record = |path: &Path, result: Result<()>| {
        if let Err(error) = result {
            if matches!(&error, WinError::Io(error) if error.kind() == io::ErrorKind::NotFound) {
                return;
            }
            first_error.get_or_insert_with(|| {
                WinError::CommandFailed(format!("NTFS compression for {}: {error}", path.display()))
            });
        }
    };

    let mut pending = vec![root.to_owned()];
    while let Some(path) = pending.pop() {
        let flags = match attributes(&path) {
            Ok(flags) => flags,
            Err(error) => {
                record(&path, Err(error.into()));
                continue;
            }
        };
        if flags & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            continue;
        }
        if flags & FILE_ATTRIBUTE_COMPRESSED != 0 {
            record(&path, clear_ntfs_compression_entry(&path));
        }
        if flags & FILE_ATTRIBUTE_DIRECTORY != 0 {
            let result = visit_directory_entries(&path, |child, flags| {
                if flags & FILE_ATTRIBUTE_DIRECTORY != 0 {
                    pending.push(child);
                } else if flags & FILE_ATTRIBUTE_COMPRESSED != 0 {
                    record(&child, clear_ntfs_compression_entry(&child));
                }
                false
            });
            record(&path, result.map(|_| ()).map_err(Into::into));
        }
    }
    first_error.map_or(Ok(()), Err)
}

pub(crate) fn powershell(script: &str, envs: &[(&str, &OsStr)]) -> Result<String> {
    powershell_with_timeout(script, envs, Duration::from_secs(120))
}

pub(crate) fn powershell_with_timeout(
    script: &str,
    envs: &[(&str, &OsStr)],
    timeout: Duration,
) -> Result<String> {
    run_powershell(script, envs, timeout, None)
}

pub(crate) fn powershell_streaming_with_timeout(
    script: &str,
    envs: &[(&str, &OsStr)],
    timeout: Duration,
    on_step: &mut dyn FnMut(&str),
) -> Result<String> {
    run_powershell(script, envs, timeout, Some(on_step))
}

enum PowerShellOutput {
    Step(String),
    Stdout(io::Result<Vec<u8>>),
    Stderr(io::Result<Vec<u8>>),
}

thread_local! {
    static POWERSHELL_DEADLINE: Cell<Option<Instant>> = const { Cell::new(None) };
}

// Leave time for an elevated helper to return a response after killing PowerShell.
pub(crate) fn with_powershell_deadline<T>(deadline: Instant, run: impl FnOnce() -> T) -> T {
    struct ResetDeadline(Option<Instant>);
    impl Drop for ResetDeadline {
        fn drop(&mut self) {
            POWERSHELL_DEADLINE.set(self.0);
        }
    }
    let _reset = ResetDeadline(POWERSHELL_DEADLINE.replace(Some(deadline)));
    run()
}

fn run_powershell(
    script: &str,
    envs: &[(&str, &OsStr)],
    timeout: Duration,
    mut on_step: Option<&mut dyn FnMut(&str)>,
) -> Result<String> {
    let started = Instant::now();
    let timeout = POWERSHELL_DEADLINE.get().map_or(timeout, |deadline| {
        timeout.min(deadline.saturating_duration_since(started))
    });
    if timeout.is_zero() {
        return Err(WinError::CommandFailed(
            "PowerShell could not start before the helper deadline".into(),
        ));
    }
    let mut dir = [0; 32768];
    let len = unsafe { GetSystemDirectoryW(dir.as_mut_ptr(), dir.len() as u32) } as usize;
    if len == 0 || len >= dir.len() {
        return Err(io::Error::last_os_error().into());
    }
    let dir = PathBuf::from(from_wide(&dir));
    let ps = dir.join(r"WindowsPowerShell\v1.0");
    let mut child = Command::new(ps.join("powershell.exe"))
        .current_dir(dir)
        .env("PSModulePath", ps.join("Modules"))
        .envs(envs.iter().copied())
        .creation_flags(CREATE_NO_WINDOW)
        .args(["-NoProfile", "-NonInteractive", "-Command"])
        .arg(format!("$ErrorActionPreference = 'Stop'; [Console]::OutputEncoding = [Text.UTF8Encoding]::new($false); {script}"))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut stdout = BufReader::new(child.stdout.take().expect("piped stdout"));
    let mut stderr = child.stderr.take().expect("piped stderr");
    let (send, recv) = mpsc::channel();
    let send_stdout = send.clone();
    let streaming = on_step.is_some();
    thread::spawn(move || {
        let mut collect = || -> io::Result<Vec<u8>> {
            let mut output = Vec::new();
            if streaming {
                let mut line = Vec::new();
                while stdout.read_until(b'\n', &mut line)? != 0 {
                    if let Some(step) = line.strip_prefix(b"STEP:") {
                        if send_stdout
                            .send(PowerShellOutput::Step(
                                String::from_utf8_lossy(step).trim().into(),
                            ))
                            .is_err()
                        {
                            break;
                        }
                    } else {
                        output.extend_from_slice(&line);
                    }
                    line.clear();
                }
            } else {
                stdout.read_to_end(&mut output)?;
            }
            Ok(output)
        };
        let _ = send_stdout.send(PowerShellOutput::Stdout(collect()));
    });
    thread::spawn(move || {
        let mut output = Vec::new();
        let result = stderr.read_to_end(&mut output).map(|_| output);
        let _ = send.send(PowerShellOutput::Stderr(result));
    });

    let mut stdout = None;
    let mut stderr = None;
    let status = loop {
        let result = child.try_wait();
        match result {
            Ok(Some(status)) if stdout.is_some() && stderr.is_some() => break status,
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(error.into());
            }
            _ => {}
        }
        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            let _ = child.kill();
            let _ = child.wait();
            return Err(WinError::CommandFailed(format!(
                "PowerShell timed out after {timeout:?}"
            )));
        }
        let poll = remaining.min(Duration::from_millis(50));
        match recv.recv_timeout(poll) {
            Ok(PowerShellOutput::Step(step)) => {
                if let Some(callback) = on_step.as_mut() {
                    callback(&step);
                }
            }
            Ok(PowerShellOutput::Stdout(output)) => stdout = Some(output),
            Ok(PowerShellOutput::Stderr(output)) => stderr = Some(output),
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => thread::sleep(poll),
        }
    };
    let stderr = stderr.expect("collected stderr")?;
    if !status.success() {
        return Err(WinError::CommandFailed(format!(
            "PowerShell {}: {}",
            status,
            String::from_utf8_lossy(&stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&stdout.expect("collected stdout")?)
        .trim()
        .to_owned())
}

#[cfg(test)]
#[path = "../tests/phase3b/powershell_progress.rs"]
mod powershell_progress_tests;

#[cfg(test)]
mod ntfs_compression_tests {
    use super::*;
    use std::os::windows::process::CommandExt;

    fn is_ntfs(path: &Path) -> bool {
        match crate::volumes::verify_ntfs_mount_root(path) {
            Ok(()) => true,
            Err(WinError::NotNtfs(_)) => false,
            Err(error) => panic!("failed to verify the temp volume filesystem: {error}"),
        }
    }

    fn set_compressed(path: &Path) {
        const COMPRESSION_FORMAT_DEFAULT: u16 = 1;
        let name = wide(path);
        let handle = unsafe {
            CreateFileW(
                name.as_ptr(),
                FILE_READ_DATA | FILE_WRITE_DATA,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                null(),
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            )
        };
        assert_ne!(handle, INVALID_HANDLE_VALUE, "open {}", path.display());
        let handle = Handle(handle);
        let mut bytes_returned = 0;
        let result = unsafe {
            DeviceIoControl(
                handle.0,
                FSCTL_SET_COMPRESSION,
                (&COMPRESSION_FORMAT_DEFAULT as *const u16).cast(),
                size_of::<u16>() as u32,
                null_mut(),
                0,
                &mut bytes_returned,
                null_mut(),
            )
        };
        assert_ne!(
            result,
            0,
            "compress {}: {}",
            path.display(),
            io::Error::last_os_error()
        );
        assert_ne!(
            attributes(path).unwrap() & FILE_ATTRIBUTE_COMPRESSED,
            0,
            "NTFS did not mark {} compressed",
            path.display()
        );
    }

    fn set_readonly(path: &Path) {
        ok(unsafe { SetFileAttributesW(wide(path).as_ptr(), FILE_ATTRIBUTE_READONLY) }).unwrap();
        assert_eq!(
            attributes(path).unwrap() & (FILE_ATTRIBUTE_COMPRESSED | FILE_ATTRIBUTE_READONLY),
            FILE_ATTRIBUTE_COMPRESSED | FILE_ATTRIBUTE_READONLY,
            "setting only READONLY should preserve compression on {}",
            path.display()
        );
    }

    fn create_junction(link: &Path, target: &Path) {
        let command = format!("mklink /J \"{}\" \"{}\"", link.display(), target.display());
        let output = Command::new("cmd.exe")
            .args(["/D", "/C"])
            .raw_arg(command.as_str())
            .output()
            .expect("start cmd.exe to create a junction");
        assert!(
            output.status.success(),
            "mklink /J failed for {} -> {}: {}{}",
            link.display(),
            target.display(),
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    #[test]
    fn clears_compressed_tree_and_preserves_readonly_without_inheriting_compression() {
        let temp = tempfile::tempdir().unwrap();
        if !is_ntfs(temp.path()) {
            eprintln!("skipping NTFS compression test because the temp volume is not NTFS");
            return;
        }

        let root = temp.path().join("pool");
        let child = root.join("child");
        let regular = child.join("regular.bin");
        let readonly = child.join("readonly.bin");
        fs::create_dir_all(&child).unwrap();
        fs::write(&regular, vec![0x4d; 16 * 1024]).unwrap();
        fs::write(&readonly, vec![0x73; 16 * 1024]).unwrap();

        for path in [&root, &child, &regular, &readonly] {
            set_compressed(path);
        }
        set_readonly(&readonly);
        assert!(is_ntfs_compressed(&root).unwrap());

        clear_ntfs_compression(&root).unwrap();

        for path in [&root, &child, &regular, &readonly] {
            assert!(
                !is_ntfs_compressed(path).unwrap(),
                "{} remained compressed",
                path.display()
            );
            assert_eq!(
                attributes(path).unwrap() & FILE_ATTRIBUTE_COMPRESSED,
                0,
                "{} retained its compressed attribute",
                path.display()
            );
        }
        assert_ne!(
            attributes(&readonly).unwrap() & FILE_ATTRIBUTE_READONLY,
            0,
            "compression clearing removed the read-only attribute"
        );

        let created_after_clear = child.join("created-after-clear.bin");
        fs::write(&created_after_clear, vec![0x2a; 8192]).unwrap();
        assert_eq!(
            attributes(&created_after_clear).unwrap() & FILE_ATTRIBUTE_COMPRESSED,
            0
        );
    }

    #[test]
    fn detects_and_clears_a_compressed_child_under_an_uncompressed_root() {
        let temp = tempfile::tempdir().unwrap();
        if !is_ntfs(temp.path()) {
            eprintln!("skipping NTFS compression test because the temp volume is not NTFS");
            return;
        }

        let root = temp.path().join("pool");
        let child = root.join("child");
        let file = child.join("data.bin");
        fs::create_dir_all(&child).unwrap();
        fs::write(&file, vec![0x31; 8192]).unwrap();
        set_compressed(&file);

        assert_eq!(attributes(&root).unwrap() & FILE_ATTRIBUTE_COMPRESSED, 0);
        assert_eq!(attributes(&child).unwrap() & FILE_ATTRIBUTE_COMPRESSED, 0);
        assert!(is_ntfs_compressed(&root).unwrap());
        clear_ntfs_compression(&root).unwrap();
        assert!(!is_ntfs_compressed(&root).unwrap());
        assert_eq!(attributes(&child).unwrap() & FILE_ATTRIBUTE_COMPRESSED, 0);
        assert_eq!(attributes(&file).unwrap() & FILE_ATTRIBUTE_COMPRESSED, 0);
    }

    #[test]
    fn does_not_follow_a_junction_to_a_compressed_sibling() {
        let temp = tempfile::tempdir().unwrap();
        if !is_ntfs(temp.path()) {
            eprintln!("skipping NTFS compression test because the temp volume is not NTFS");
            return;
        }

        let root = temp.path().join("pool");
        let target = temp.path().join("external");
        let target_file = target.join("data.bin");
        let junction = root.join("linked-external");
        fs::create_dir_all(&root).unwrap();
        fs::create_dir_all(&target).unwrap();
        fs::write(&target_file, vec![0x5c; 8192]).unwrap();
        set_compressed(&target);
        set_compressed(&target_file);
        create_junction(&junction, &target);

        assert!(!is_ntfs_compressed(&root).unwrap());
        clear_ntfs_compression(&root).unwrap();
        assert!(is_ntfs_compressed(&target).unwrap());
        assert_ne!(attributes(&target).unwrap() & FILE_ATTRIBUTE_COMPRESSED, 0);
        assert_ne!(
            attributes(&target_file).unwrap() & FILE_ATTRIBUTE_COMPRESSED,
            0
        );
    }
}
