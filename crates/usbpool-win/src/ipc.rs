//! Local JSON-line IPC. Each connection carries one request and one response.

use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::mem::size_of;
use std::ops::ControlFlow;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use std::path::PathBuf;
use std::ptr::null_mut;
use std::thread;
use std::time::{Duration, Instant};

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use windows_sys::core::{BOOL, PCWSTR, PWSTR};
use windows_sys::Win32::{
    Foundation::{
        LocalFree, ERROR_BROKEN_PIPE, ERROR_NO_DATA, ERROR_PIPE_BUSY, ERROR_PIPE_CONNECTED,
        ERROR_PIPE_LISTENING, ERROR_PIPE_NOT_CONNECTED, HANDLE, INVALID_HANDLE_VALUE,
    },
    Security::{
        GetTokenInformation, TokenUser, PSECURITY_DESCRIPTOR, PSID, SECURITY_ATTRIBUTES,
        TOKEN_QUERY, TOKEN_USER,
    },
    Storage::FileSystem::{
        ReadFile, FILE_FLAG_FIRST_PIPE_INSTANCE, PIPE_ACCESS_DUPLEX, SECURITY_IDENTIFICATION,
    },
    System::IO::OVERLAPPED,
    System::Threading::{GetCurrentProcess, OpenProcessToken},
};

use crate::win::{from_wide, ok, Handle};

pub const DEFAULT_PIPE_NAME: &str = r"\\.\pipe\WinUsbPoolDaemon";
const PIPE_PREFIX: &str = r"\\.\pipe\";
const PIPE_NOWAIT: u32 = 1;
const PIPE_REJECT_REMOTE_CLIENTS: u32 = 8;
const CONNECT_TIMEOUT_MS: u32 = 5_000;
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_millis(10);
const MAX_LINE_BYTES: usize = 1024 * 1024;

// The locked windows-sys features omit Pipes and Security::Authorization.
#[link(name = "kernel32")]
extern "system" {
    fn ConvertSidToStringSidW(sid: PSID, string_sid: *mut PWSTR) -> BOOL;

    fn CreateNamedPipeW(
        name: PCWSTR,
        open_mode: u32,
        pipe_mode: u32,
        instances: u32,
        output_buffer_size: u32,
        input_buffer_size: u32,
        default_timeout: u32,
        security_attributes: *const SECURITY_ATTRIBUTES,
    ) -> HANDLE;
    fn ConnectNamedPipe(pipe: HANDLE, overlapped: *mut OVERLAPPED) -> BOOL;
    fn DisconnectNamedPipe(pipe: HANDLE) -> BOOL;
    fn WaitNamedPipeW(name: PCWSTR, timeout: u32) -> BOOL;
}

fn pipe_sddl(elevated: bool, user_sid: &str) -> String {
    // Elevated daemons can mount arbitrary paths. Keep non-elevated clients outside this UAC boundary.
    let principal = if elevated { "BA" } else { user_sid };
    format!("D:P(A;;GA;;;{principal})(A;;GA;;;SY)")
}

fn current_user_sid() -> io::Result<String> {
    let mut token = null_mut();
    ok(unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) })?;
    let token = Handle(token);
    let mut bytes = 0;
    // The first query returns the required buffer size.
    unsafe { GetTokenInformation(token.0, TokenUser, null_mut(), 0, &mut bytes) };
    if (bytes as usize) < size_of::<TOKEN_USER>() {
        return Err(io::Error::last_os_error());
    }
    let mut data = vec![0usize; (bytes as usize).div_ceil(size_of::<usize>())];
    ok(unsafe {
        GetTokenInformation(
            token.0,
            TokenUser,
            data.as_mut_ptr().cast(),
            bytes,
            &mut bytes,
        )
    })?;
    // The aligned buffer contains TOKEN_USER and its SID storage.
    let user = unsafe { &*data.as_ptr().cast::<TOKEN_USER>() };
    let mut sid = null_mut();
    ok(unsafe { ConvertSidToStringSidW(user.User.Sid, &mut sid) })?;
    let mut len = 0;
    unsafe {
        while *sid.add(len) != 0 {
            len += 1;
        }
    }
    let value = from_wide(unsafe { std::slice::from_raw_parts(sid, len) });
    unsafe { LocalFree(sid.cast()) };
    Ok(value.to_string_lossy().into_owned())
}

#[link(name = "advapi32")]
extern "system" {
    fn ConvertStringSecurityDescriptorToSecurityDescriptorW(
        sddl: PCWSTR,
        revision: u32,
        descriptor: *mut PSECURITY_DESCRIPTOR,
        size: *mut u32,
    ) -> BOOL;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DaemonRequest {
    Ping,
    ListMounts,
    Mount {
        pool_id: String,
        mount_point: String,
        members: Vec<PathBuf>,
        meta_dir: PathBuf,
        degraded: bool,
        #[serde(default)]
        network_mode: bool,
    },
    Unmount {
        pool_id: String,
        drain: bool,
    },
    Shutdown {
        drain: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DaemonResponse {
    Pong { pid: u32 },
    Mounts { mounts: Vec<DaemonMountInfo> },
    Ok { message: String },
    Error { message: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonMountInfo {
    pub pool_id: String,
    pub mount_point: String,
    pub degraded: bool,
    pub faulted: bool,
}

pub struct IpcServer {
    pipe: File,
}

impl IpcServer {
    pub fn bind(name: &str) -> io::Result<Self> {
        let name = pipe_name(name)?;
        let wide = wide(&name);
        let mut descriptor = null_mut();
        let elevated = crate::admin::is_elevated();
        let user_sid = if elevated {
            String::new()
        } else {
            current_user_sid()?
        };
        let sddl = self::wide(&pipe_sddl(elevated, &user_sid));
        if unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl.as_ptr(),
                1,
                &mut descriptor,
                null_mut(),
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        let security = SECURITY_ATTRIBUTES {
            nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor,
            bInheritHandle: 0,
        };
        let handle = unsafe {
            CreateNamedPipeW(
                wide.as_ptr(),
                PIPE_ACCESS_DUPLEX | FILE_FLAG_FIRST_PIPE_INSTANCE,
                PIPE_NOWAIT | PIPE_REJECT_REMOTE_CLIENTS,
                1,
                64 * 1024,
                64 * 1024,
                CONNECT_TIMEOUT_MS,
                &security,
            )
        };
        let result = if handle == INVALID_HANDLE_VALUE {
            Err(io::Error::last_os_error())
        } else {
            // CreateNamedPipeW returned an owned handle.
            Ok(Self {
                pipe: unsafe { File::from_raw_handle(handle) },
            })
        };
        unsafe { LocalFree(descriptor) };
        result
    }

    /// Serve until cancellation or until the handler returns Break with its final response.
    pub fn serve(
        &mut self,
        cancelled: impl Fn() -> bool,
        mut handle: impl FnMut(DaemonRequest) -> ControlFlow<DaemonResponse, DaemonResponse>,
    ) -> io::Result<()> {
        while !cancelled() {
            let pipe = self.pipe.as_raw_handle();
            if unsafe { ConnectNamedPipe(pipe, null_mut()) } != 0 {
                // In nonblocking mode this means the instance is ready for a connection.
                continue;
            }
            let error = io::Error::last_os_error();
            match error.raw_os_error().map(|code| code as u32) {
                Some(ERROR_PIPE_LISTENING) => thread::sleep(POLL_INTERVAL),
                Some(ERROR_NO_DATA) => disconnect(pipe)?,
                Some(ERROR_PIPE_CONNECTED) => {
                    let mut connection = Connection::new(&self.pipe, &cancelled);
                    let outcome = match read_line(&mut connection) {
                        Ok(request) if !cancelled() => handle(request),
                        Ok(_) => break,
                        Err(error) => ControlFlow::Continue(DaemonResponse::Error {
                            message: format!("reading daemon request: {error}"),
                        }),
                    };
                    let (response, stop) = match outcome {
                        ControlFlow::Continue(response) => (response, false),
                        ControlFlow::Break(response) => (response, true),
                    };
                    // A stalled or disconnected client cannot stop the server.
                    let mut connection = Connection::new(&self.pipe, &cancelled);
                    if write_line(&mut connection, &response).is_ok() {
                        // The client closes after reading the response. DisconnectNamedPipe
                        // discards unread data, and FlushFileBuffers can block indefinitely.
                        let _ = connection.read(&mut [0]);
                    }
                    disconnect(pipe)?;
                    if stop {
                        break;
                    }
                }
                _ => return Err(error),
            }
        }
        Ok(())
    }
}

fn disconnect(pipe: HANDLE) -> io::Result<()> {
    if unsafe { DisconnectNamedPipe(pipe) } != 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(ERROR_PIPE_NOT_CONNECTED as i32) {
        return Ok(());
    }
    Err(error)
}

pub struct IpcClient {
    name: String,
}

impl IpcClient {
    pub fn new(name: &str) -> io::Result<Self> {
        Ok(Self {
            name: pipe_name(name)?,
        })
    }

    pub fn request(&self, request: &DaemonRequest) -> io::Result<DaemonResponse> {
        let mut open = OpenOptions::new();
        open.read(true)
            .write(true)
            .security_qos_flags(SECURITY_IDENTIFICATION);
        let name = wide(&self.name);
        let deadline = Instant::now() + Duration::from_millis(CONNECT_TIMEOUT_MS.into());
        let mut pipe = loop {
            match open.open(&self.name) {
                Ok(pipe) => break pipe,
                Err(error) if error.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(io::Error::from(io::ErrorKind::TimedOut));
                    }
                    if unsafe { WaitNamedPipeW(name.as_ptr(), remaining.as_millis().max(1) as u32) }
                        == 0
                    {
                        return Err(io::Error::last_os_error());
                    }
                }
                Err(error) => return Err(error),
            }
        };
        write_line(&mut pipe, request)?;
        read_line(pipe)
    }
}

fn pipe_name(name: &str) -> io::Result<String> {
    let suffix = name
        .get(PIPE_PREFIX.len()..)
        .filter(|_| name[..PIPE_PREFIX.len()].eq_ignore_ascii_case(PIPE_PREFIX))
        .unwrap_or(name);
    if suffix.is_empty()
        || suffix.contains(['\\', '/', '\0'])
        || PIPE_PREFIX.len() + suffix.encode_utf16().count() > 256
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a local named pipe",
        ));
    }
    Ok(format!("{PIPE_PREFIX}{suffix}"))
}

fn wide(value: &str) -> Vec<u16> {
    value.encode_utf16().chain([0]).collect()
}

fn read_line<T: DeserializeOwned>(input: impl Read) -> io::Result<T> {
    let mut line = Vec::new();
    BufReader::new(input.take(MAX_LINE_BYTES as u64)).read_until(b'\n', &mut line)?;
    if line.last() != Some(&b'\n') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "missing or oversized JSON line",
        ));
    }
    Ok(serde_json::from_slice(&line)?)
}

fn write_line(output: &mut impl Write, value: &impl Serialize) -> io::Result<()> {
    let mut line = serde_json::to_vec(value)?;
    if line.len() >= MAX_LINE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "oversized JSON line",
        ));
    }
    line.push(b'\n');
    output.write_all(&line)
}

struct Connection<'a, F> {
    pipe: &'a File,
    cancelled: &'a F,
    deadline: Instant,
}

impl<'a, F: Fn() -> bool> Connection<'a, F> {
    fn new(pipe: &'a File, cancelled: &'a F) -> Self {
        Self {
            pipe,
            cancelled,
            deadline: Instant::now() + IO_TIMEOUT,
        }
    }

    fn check(&self) -> io::Result<()> {
        if (self.cancelled)() {
            return Err(io::Error::from(io::ErrorKind::ConnectionAborted));
        }
        if Instant::now() >= self.deadline {
            return Err(io::Error::from(io::ErrorKind::TimedOut));
        }
        Ok(())
    }
}

impl<F: Fn() -> bool> Read for Connection<'_, F> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        loop {
            self.check()?;
            let mut read = 0;
            // Preserve ERROR_NO_DATA on a nonblocking pipe. File::read can report it as EOF.
            if unsafe {
                ReadFile(
                    self.pipe.as_raw_handle(),
                    buffer.as_mut_ptr(),
                    buffer.len() as u32,
                    &mut read,
                    null_mut(),
                )
            } != 0
            {
                return Ok(read as usize);
            }
            let error = io::Error::last_os_error();
            match error.raw_os_error().map(|code| code as u32) {
                Some(ERROR_NO_DATA) => thread::sleep(POLL_INTERVAL),
                Some(ERROR_BROKEN_PIPE | ERROR_PIPE_NOT_CONNECTED) => return Ok(0),
                _ => return Err(error),
            }
        }
    }
}

impl<F: Fn() -> bool> Write for Connection<'_, F> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        loop {
            self.check()?;
            match self.pipe.write(buffer) {
                Ok(0) if !buffer.is_empty() => thread::sleep(POLL_INTERVAL),
                result => return result,
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "../tests/phase3b/ipc_sddl.rs"]
mod ipc_sddl_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mount_request_defaults_to_disk_and_accepts_network_mode() {
        let mut json = serde_json::json!({
            "Mount": {
                "pool_id": "archive",
                "mount_point": "M:",
                "members": ["member"],
                "meta_dir": "meta",
                "degraded": false
            }
        });
        let legacy: DaemonRequest = serde_json::from_value(json.clone()).unwrap();
        assert!(matches!(
            legacy,
            DaemonRequest::Mount {
                network_mode: false,
                ..
            }
        ));

        json["Mount"]["network_mode"] = true.into();
        let request: DaemonRequest = serde_json::from_value(json.clone()).unwrap();
        assert!(matches!(
            request,
            DaemonRequest::Mount {
                network_mode: true,
                ..
            }
        ));
        assert_eq!(serde_json::to_value(request).unwrap(), json);
    }
}
