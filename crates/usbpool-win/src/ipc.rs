//! Local JSON-line IPC. Each connection carries one request and one response.

use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::mem::size_of;
use std::ops::ControlFlow;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle};
use std::path::PathBuf;
use std::ptr::null_mut;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use windows_sys::core::{BOOL, PCWSTR, PWSTR};
use windows_sys::Win32::{
    Foundation::{
        LocalFree, ERROR_BROKEN_PIPE, ERROR_NO_DATA, ERROR_PIPE_BUSY, ERROR_PIPE_CONNECTED,
        ERROR_PIPE_LISTENING, ERROR_PIPE_NOT_CONNECTED, ERROR_SEM_TIMEOUT, HANDLE,
        INVALID_HANDLE_VALUE,
    },
    Security::{
        GetTokenInformation, TokenUser, PSECURITY_DESCRIPTOR, PSID, SECURITY_ATTRIBUTES,
        TOKEN_QUERY, TOKEN_USER,
    },
    Storage::FileSystem::{
        ReadFile, FILE_FLAG_FIRST_PIPE_INSTANCE, PIPE_ACCESS_DUPLEX, SECURITY_IDENTIFICATION,
    },
    System::Threading::{GetCurrentProcess, OpenProcessToken},
    System::IO::OVERLAPPED,
};

use crate::win::{from_wide, ok, Handle};

pub const DEFAULT_PIPE_NAME: &str = r"\\.\pipe\WinUsbPoolDaemon";
const PIPE_PREFIX: &str = r"\\.\pipe\";
const PIPE_NOWAIT: u32 = 1;
const PIPE_REJECT_REMOTE_CLIENTS: u32 = 8;
const PIPE_UNLIMITED_INSTANCES: u32 = 255;
const PIPE_BUFFER_BYTES: usize = 64 * 1024;
const CONNECT_TIMEOUT_MS: u32 = 5_000;
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const LONG_RESPONSE_TIMEOUT: Duration = Duration::from_secs(300);
const POLL_INTERVAL: Duration = Duration::from_millis(10);
const MAX_LINE_BYTES: usize = 1024 * 1024;
pub const MAX_JOB_LIST_BYTES: usize = MAX_LINE_BYTES * 3 / 4;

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
    fn SetNamedPipeHandleState(
        pipe: HANDLE,
        mode: *const u32,
        max_collection_count: *const u32,
        collect_data_timeout: *const u32,
    ) -> BOOL;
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
        read_only: bool,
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
    StartUnmount {
        pool_id: String,
        drain: bool,
        #[serde(default)]
        request_id: Option<String>,
    },
    JobStatus {
        job_id: String,
    },
    ListJobs,
    CancelJob {
        job_id: String,
    },
    // The legacy unit variant sends "ListJobs". The paginated form uses the
    // same wire name with an object payload.
    #[serde(untagged)]
    ListJobsPage(ListJobsPageRequest),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ListJobsPageRequest {
    ListJobs {
        #[serde(default)]
        after_job_id: Option<u64>,
        #[serde(default)]
        limit: Option<usize>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DaemonResponse {
    Pong {
        pid: u32,
    },
    Mounts {
        mounts: Vec<DaemonMountInfo>,
    },
    Ok {
        message: String,
    },
    Error {
        message: String,
    },
    JobAccepted {
        job: DaemonJobInfo,
        #[serde(default)]
        effective_drain: bool,
        #[serde(default)]
        joined_existing: bool,
    },
    Job {
        job: DaemonJobInfo,
    },
    Jobs {
        jobs: Vec<DaemonJobInfo>,
        #[serde(default)]
        next_after_job_id: Option<u64>,
        #[serde(default)]
        has_more: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DaemonJobKind {
    Unmount,
    Shutdown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DaemonJobState {
    Pending,
    Running,
    Cancelling,
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonJobInfo {
    pub job_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    pub pool_id: String,
    pub kind: DaemonJobKind,
    pub state: DaemonJobState,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DaemonMountInfo {
    pub pool_id: String,
    pub mount_point: String,
    pub degraded: bool,
    pub faulted: bool,
}

pub struct IpcServer {
    name: Vec<u16>,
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
        let result = create_instance(&wide, FILE_FLAG_FIRST_PIPE_INSTANCE, &security);
        unsafe { LocalFree(descriptor) };
        Ok(Self {
            name: wide,
            pipe: result?,
        })
    }

    /// Serve until cancellation or until the handler returns Break with its final response.
    pub fn serve(
        &mut self,
        cancelled: impl Fn() -> bool,
        mut handle: impl FnMut(DaemonRequest) -> ControlFlow<DaemonResponse, DaemonResponse>,
    ) -> io::Result<()> {
        while accept(&self.pipe, &cancelled)? {
            let stop = respond(&self.pipe, &cancelled, &cancelled, &mut handle);
            disconnect(self.pipe.as_raw_handle())?;
            if stop {
                break;
            }
        }
        Ok(())
    }

    /// Serve each accepted connection on its own worker. A Break sends its
    /// final response, stops acceptance, and lets in-flight handlers finish.
    pub fn serve_concurrent(
        &mut self,
        cancelled: impl Fn() -> bool + Sync,
        handle: impl Fn(DaemonRequest) -> ControlFlow<DaemonResponse, DaemonResponse> + Sync,
    ) -> io::Result<()> {
        let stopping = AtomicBool::new(false);
        let stop_accepting = || stopping.load(Ordering::Acquire) || cancelled();
        thread::scope(|scope| {
            let mut workers: Vec<thread::ScopedJoinHandle<'_, ()>> = Vec::new();
            let result = (|| {
                while !stop_accepting() {
                    workers.retain(|worker| !worker.is_finished());
                    // Reserve one pipe instance for the listener.
                    if workers.len() >= PIPE_UNLIMITED_INSTANCES as usize - 1 {
                        thread::sleep(POLL_INTERVAL);
                        continue;
                    }
                    if !accept(&self.pipe, &stop_accepting)? {
                        break;
                    }
                    // Additional instances share the original pipe object's security.
                    let next = create_instance(&self.name, 0, std::ptr::null())?;
                    let pipe = std::mem::replace(&mut self.pipe, next);
                    workers.push(thread::Builder::new().spawn_scoped(scope, {
                        let cancelled = &cancelled;
                        let stop_accepting = &stop_accepting;
                        let handle = &handle;
                        let stopping = &stopping;
                        move || {
                            if respond(&pipe, stop_accepting, cancelled, handle) {
                                stopping.store(true, Ordering::Release);
                            }
                            let _ = disconnect(pipe.as_raw_handle());
                        }
                    })?);
                }
                Ok(())
            })();
            stopping.store(true, Ordering::Release);
            result
        })
    }
}

fn create_instance(
    name: &[u16],
    flags: u32,
    security: *const SECURITY_ATTRIBUTES,
) -> io::Result<File> {
    let handle = unsafe {
        CreateNamedPipeW(
            name.as_ptr(),
            PIPE_ACCESS_DUPLEX | flags,
            PIPE_NOWAIT | PIPE_REJECT_REMOTE_CLIENTS,
            PIPE_UNLIMITED_INSTANCES,
            PIPE_BUFFER_BYTES as u32,
            PIPE_BUFFER_BYTES as u32,
            CONNECT_TIMEOUT_MS,
            security,
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { File::from_raw_handle(handle) })
}

fn accept(pipe: &File, cancelled: &impl Fn() -> bool) -> io::Result<bool> {
    let pipe = pipe.as_raw_handle();
    while !cancelled() {
        if unsafe { ConnectNamedPipe(pipe, null_mut()) } != 0 {
            // In nonblocking mode this means the instance is ready for a connection.
            continue;
        }
        let error = io::Error::last_os_error();
        match error.raw_os_error().map(|code| code as u32) {
            Some(ERROR_PIPE_LISTENING) => thread::sleep(POLL_INTERVAL),
            Some(ERROR_NO_DATA) => disconnect(pipe)?,
            Some(ERROR_PIPE_CONNECTED) => return Ok(true),
            _ => return Err(error),
        }
    }
    Ok(false)
}

fn respond(
    pipe: &File,
    stop_reading: &impl Fn() -> bool,
    stop_writing: &impl Fn() -> bool,
    handle: impl FnOnce(DaemonRequest) -> ControlFlow<DaemonResponse, DaemonResponse>,
) -> bool {
    let request = read_line(Connection::new(pipe, stop_reading, IO_TIMEOUT));
    if stop_reading() {
        return false;
    }
    let outcome = match request {
        Ok(request) => handle(request),
        Err(error) => ControlFlow::Continue(DaemonResponse::Error {
            message: format!("reading daemon request: {error}"),
        }),
    };
    let (response, stop) = match outcome {
        ControlFlow::Continue(response) => (response, false),
        ControlFlow::Break(response) => (response, true),
    };
    // Send shutdown replies even as acceptance stops, unless the server itself was cancelled.
    let mut connection = Connection::new(pipe, stop_writing, IO_TIMEOUT);
    if write_line(&mut connection, &response).is_ok() {
        // The client closes after reading. DisconnectNamedPipe discards unread
        // data, and FlushFileBuffers can block indefinitely.
        let _ = connection.read(&mut [0]);
    }
    stop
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
        let timeout = match request {
            DaemonRequest::Mount { .. }
            | DaemonRequest::Unmount { .. }
            | DaemonRequest::Shutdown { .. } => LONG_RESPONSE_TIMEOUT,
            _ => IO_TIMEOUT,
        };
        self.request_with_timeout(request, timeout)
    }

    /// Limit the wait for the complete response after writing the request.
    /// Connecting and writing have separate time limits.
    pub fn request_with_timeout(
        &self,
        request: &DaemonRequest,
        timeout: Duration,
    ) -> io::Result<DaemonResponse> {
        let mut open = OpenOptions::new();
        open.read(true)
            .write(true)
            .security_qos_flags(SECURITY_IDENTIFICATION);
        let name = wide(&self.name);
        let deadline = Instant::now() + Duration::from_millis(CONNECT_TIMEOUT_MS.into());
        let pipe = loop {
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
                        let error = io::Error::last_os_error();
                        if error.raw_os_error() == Some(ERROR_SEM_TIMEOUT as i32) {
                            return Err(io::Error::from(io::ErrorKind::TimedOut));
                        }
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
        };
        ok(unsafe {
            SetNamedPipeHandleState(
                pipe.as_raw_handle(),
                &PIPE_NOWAIT,
                std::ptr::null(),
                std::ptr::null(),
            )
        })?;
        write_line(&mut Connection::new(&pipe, &|| false, IO_TIMEOUT), request)?;
        read_line(Connection::new(&pipe, &|| false, timeout))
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
    started: Instant,
    timeout: Duration,
}

impl<'a, F: Fn() -> bool> Connection<'a, F> {
    fn new(pipe: &'a File, cancelled: &'a F, timeout: Duration) -> Self {
        Self {
            pipe,
            cancelled,
            started: Instant::now(),
            timeout,
        }
    }

    fn check(&self) -> io::Result<()> {
        if (self.cancelled)() {
            return Err(io::Error::from(io::ErrorKind::ConnectionAborted));
        }
        if self.started.elapsed() >= self.timeout {
            return Err(io::Error::from(io::ErrorKind::TimedOut));
        }
        Ok(())
    }

    fn wait(&self) {
        thread::sleep(POLL_INTERVAL.min(self.timeout.saturating_sub(self.started.elapsed())));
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
                Some(ERROR_NO_DATA) => self.wait(),
                Some(ERROR_BROKEN_PIPE | ERROR_PIPE_NOT_CONNECTED) => return Ok(0),
                _ => return Err(error),
            }
        }
    }
}

impl<F: Fn() -> bool> Write for Connection<'_, F> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        // A nowait write larger than the pipe quota can make no progress.
        let buffer = &buffer[..buffer.len().min(PIPE_BUFFER_BYTES)];
        loop {
            self.check()?;
            match self.pipe.write(buffer) {
                Ok(0) if !buffer.is_empty() => self.wait(),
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
    fn legacy_requests_and_responses_keep_their_wire_format() {
        for wire in [
            r#""Ping""#,
            r#""ListMounts""#,
            r#""ListJobs""#,
            r#"{"Unmount":{"pool_id":"archive","drain":true}}"#,
            r#"{"Shutdown":{"drain":false}}"#,
        ] {
            let request: DaemonRequest = serde_json::from_str(wire).unwrap();
            assert_eq!(serde_json::to_string(&request).unwrap(), wire);
        }
        for wire in [
            r#"{"Pong":{"pid":42}}"#,
            r#"{"Mounts":{"mounts":[{"pool_id":"archive","mount_point":"M:","degraded":false,"faulted":true}]}}"#,
            r#"{"Ok":{"message":"done"}}"#,
            r#"{"Error":{"message":"failed"}}"#,
        ] {
            let response: DaemonResponse = serde_json::from_str(wire).unwrap();
            assert_eq!(serde_json::to_string(&response).unwrap(), wire);
        }
    }

    #[test]
    fn job_messages_allow_missing_optional_fields() {
        let wire = r#"{"StartUnmount":{"pool_id":"archive","drain":true}}"#;
        assert!(matches!(
            serde_json::from_str::<DaemonRequest>(wire).unwrap(),
            DaemonRequest::StartUnmount {
                request_id: None,
                ..
            }
        ));
        let wire = r#"{"JobAccepted":{"job":{"job_id":"1","pool_id":"archive","kind":"Unmount","state":"Pending"}}}"#;
        let response: DaemonResponse = serde_json::from_str(wire).unwrap();
        assert!(matches!(
            &response,
            DaemonResponse::JobAccepted { job, effective_drain: false, joined_existing: false }
                if job.request_id.is_none() && job.message.is_empty()
        ));
        assert_eq!(
            serde_json::from_str::<DaemonResponse>(&serde_json::to_string(&response).unwrap())
                .unwrap(),
            response
        );
    }

    #[test]
    fn job_list_accepts_legacy_and_paginated_wire_messages() {
        for (wire, after_job_id, limit) in [
            (r#"{"ListJobs":{}}"#, None, None),
            (
                r#"{"ListJobs":{"after_job_id":23,"limit":5}}"#,
                Some(23),
                Some(5),
            ),
        ] {
            let request = DaemonRequest::ListJobsPage(ListJobsPageRequest::ListJobs {
                after_job_id,
                limit,
            });
            assert_eq!(
                serde_json::from_str::<DaemonRequest>(wire).unwrap(),
                request
            );
            assert_eq!(
                serde_json::from_str::<DaemonRequest>(&serde_json::to_string(&request).unwrap())
                    .unwrap(),
                request
            );
        }
        assert_eq!(
            serde_json::from_str::<DaemonResponse>(r#"{"Jobs":{"jobs":[]}}"#).unwrap(),
            DaemonResponse::Jobs {
                jobs: Vec::new(),
                next_after_job_id: None,
                has_more: false,
            }
        );
    }

    #[test]
    fn mount_request_defaults_to_writable_disk_and_accepts_both_flags() {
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
                read_only: false,
                ..
            }
        ));

        json["Mount"]["network_mode"] = true.into();
        json["Mount"]["read_only"] = true.into();
        let request: DaemonRequest = serde_json::from_value(json.clone()).unwrap();
        assert!(matches!(
            request,
            DaemonRequest::Mount {
                network_mode: true,
                read_only: true,
                degraded: false,
                ..
            }
        ));
        assert_eq!(serde_json::to_value(request).unwrap(), json);
    }
}
