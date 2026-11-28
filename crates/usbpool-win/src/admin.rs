use std::{
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, Seek, Write},
    mem,
    os::windows::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    ptr::null_mut,
};

use serde::{Deserialize, Serialize};
use uuid::Uuid;
use windows_sys::Win32::{
    Foundation::{ERROR_CANCELLED, WAIT_OBJECT_0},
    Security::{GetTokenInformation, TokenElevation, TOKEN_ELEVATION, TOKEN_QUERY},
    Storage::FileSystem::{
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ,
        FILE_SHARE_WRITE,
    },
    System::Threading::{
        GetCurrentProcess, GetExitCodeProcess, OpenProcessToken, WaitForSingleObject, INFINITE,
    },
    UI::{
        Shell::{ShellExecuteExW, SEE_MASK_NOASYNC, SEE_MASK_NOCLOSEPROCESS, SHELLEXECUTEINFOW},
        WindowsAndMessaging::SW_HIDE,
    },
};

use crate::{
    backup::UserDataCounts,
    mount_ops::{
        format_volume_exfat_checked, mount_volume_to_folder, restore_volume_drive_letter,
        MountSwitchResult,
    },
    protection::{apply_protection, inspect_protection, ProtectionApplyReport, ProtectionStatus},
    win::{attributes, ok, wide, Handle},
    Result, WinError,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum AdminOp {
    MountToFolder {
        volume_guid: String,
        folder: PathBuf,
    },
    RestoreDriveLetter {
        volume_guid: String,
        preferred_letter: Option<char>,
        managed_mount_root: PathBuf,
    },
    FormatExfat {
        volume_guid: String,
        label: String,
        cluster_bytes: u32,
        #[serde(default)]
        expected_data: Option<UserDataCounts>,
    },
    ApplyProtection {
        backend_paths: Vec<PathBuf>,
    },
    InspectProtection {
        backend_paths: Vec<PathBuf>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminBatchRequest {
    pub operations: Vec<AdminOp>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminBatchResponse {
    pub results: Vec<AdminOpResult>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "result", content = "data", rename_all = "snake_case")]
pub enum AdminOpResult {
    MountToFolder(MountSwitchResult),
    RestoreDriveLetter(char),
    FormatExfat,
    ApplyProtection(ProtectionApplyReport),
    InspectProtection(ProtectionStatus),
    Error(String),
}

pub fn is_elevated() -> bool {
    let mut token = null_mut();
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        return false;
    }
    let token = Handle(token);
    let mut elevation = TOKEN_ELEVATION::default();
    let mut returned = 0;
    let queried = unsafe {
        GetTokenInformation(
            token.0,
            TokenElevation,
            (&mut elevation as *mut TOKEN_ELEVATION).cast(),
            mem::size_of_val(&elevation) as u32,
            &mut returned,
        )
    };
    queried != 0 && elevation.TokenIsElevated != 0
}

pub fn execute_admin_batch_in_process(request: &AdminBatchRequest) -> AdminBatchResponse {
    let results = request
        .operations
        .iter()
        .map(|op| {
            let result = match op {
                AdminOp::MountToFolder {
                    volume_guid,
                    folder,
                } => mount_volume_to_folder(volume_guid, folder).map(AdminOpResult::MountToFolder),
                AdminOp::RestoreDriveLetter {
                    volume_guid,
                    preferred_letter,
                    managed_mount_root,
                } => {
                    restore_volume_drive_letter(volume_guid, *preferred_letter, managed_mount_root)
                        .map(AdminOpResult::RestoreDriveLetter)
                }
                AdminOp::FormatExfat {
                    volume_guid,
                    label,
                    cluster_bytes,
                    expected_data,
                } => {
                    format_volume_exfat_checked(volume_guid, label, *cluster_bytes, *expected_data)
                        .map(|()| AdminOpResult::FormatExfat)
                }
                AdminOp::ApplyProtection { backend_paths } => {
                    apply_protection(backend_paths).map(AdminOpResult::ApplyProtection)
                }
                AdminOp::InspectProtection { backend_paths } => {
                    inspect_protection(backend_paths).map(AdminOpResult::InspectProtection)
                }
            };
            result.unwrap_or_else(|error| AdminOpResult::Error(error.to_string()))
        })
        .collect();
    AdminBatchResponse { results }
}

const REQUEST: &str = "request.json";
const RESPONSE: &str = "response.json";

struct ExchangeDir(PathBuf);
impl ExchangeDir {
    fn new() -> io::Result<Self> {
        let dir = std::path::absolute(std::env::temp_dir())?
            .join(format!("usbpool-admin-{}", Uuid::new_v4()));
        fs::create_dir(&dir)?;
        Ok(Self(dir))
    }
}
impl Drop for ExchangeDir {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.0.join(REQUEST));
        let _ = fs::remove_file(self.0.join(RESPONSE));
        let _ = fs::remove_dir(&self.0);
    }
}

pub fn run_admin_batch(
    helper_exe: &Path,
    request: &AdminBatchRequest,
) -> Result<AdminBatchResponse> {
    if is_elevated() {
        return Ok(execute_admin_batch_in_process(request));
    }
    let helper_exe = std::path::absolute(helper_exe)?;
    let exchange = ExchangeDir::new()?;
    let request_path = exchange.0.join(REQUEST);
    let response_path = exchange.0.join(RESPONSE);
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&request_path)?;
        serde_json::to_writer(&mut file, request)?;
        file.flush()?;
    }
    let _request_lock = OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .open(&request_path)?;
    let mut response = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .open(&response_path)?;

    let mut args = OsString::from("__admin-helper --request \"");
    args.push(&request_path);
    args.push("\" --response \"");
    args.push(&response_path);
    args.push("\"");
    let args = wide(args);
    let executable = wide(helper_exe);
    let verb = wide("runas");
    let working_dir = wide(std::env::current_dir()?);
    let mut launch = SHELLEXECUTEINFOW {
        cbSize: mem::size_of::<SHELLEXECUTEINFOW>() as u32,
        fMask: SEE_MASK_NOCLOSEPROCESS | SEE_MASK_NOASYNC,
        lpVerb: verb.as_ptr(),
        lpFile: executable.as_ptr(),
        lpParameters: args.as_ptr(),
        lpDirectory: working_dir.as_ptr(),
        nShow: SW_HIDE,
        ..Default::default()
    };
    if let Err(error) = ok(unsafe { ShellExecuteExW(&mut launch) }) {
        return if error.raw_os_error() == Some(ERROR_CANCELLED as i32) {
            Err(WinError::ElevationCancelled)
        } else {
            Err(error.into())
        };
    }
    if launch.hProcess.is_null() {
        return Err(WinError::CommandFailed(
            "elevation returned no helper process".into(),
        ));
    }
    let helper = Handle(launch.hProcess);
    if unsafe { WaitForSingleObject(helper.0, INFINITE) } != WAIT_OBJECT_0 {
        return Err(io::Error::last_os_error().into());
    }
    let mut exit_code = 0;
    ok(unsafe { GetExitCodeProcess(helper.0, &mut exit_code) })?;
    if exit_code != 0 {
        return Err(WinError::CommandFailed(format!(
            "elevated helper exited with code {exit_code}"
        )));
    }
    response.rewind()?;
    Ok(serde_json::from_reader(response)?)
}

#[doc(hidden)]
pub fn execute_admin_helper(request_path: &Path, response_path: &Path) -> Result<()> {
    if !is_elevated() {
        return Err(WinError::InvalidInput(
            "the admin helper requires elevation".into(),
        ));
    }
    let valid_exchange = request_path.is_absolute()
        && request_path.file_name().is_some_and(|name| name == REQUEST)
        && response_path
            .file_name()
            .is_some_and(|name| name == RESPONSE)
        && request_path.parent() == response_path.parent()
        && request_path
            .parent()
            .and_then(Path::file_name)
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix("usbpool-admin-"))
            .is_some_and(|id| Uuid::parse_str(id).is_ok());
    if !valid_exchange {
        return Err(WinError::InvalidInput("invalid UAC exchange paths".into()));
    }
    let request = OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(request_path)?;
    let mut response = OpenOptions::new()
        .write(true)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(response_path)?;
    let parent = request_path.parent().expect("validated exchange directory");
    if [parent, request_path, response_path].iter().any(|path| {
        attributes(path).map_or(true, |flags| flags & FILE_ATTRIBUTE_REPARSE_POINT != 0)
    }) || response.metadata()?.len() != 0
    {
        return Err(WinError::InvalidInput("invalid UAC exchange files".into()));
    }
    let request: AdminBatchRequest = serde_json::from_reader::<File, _>(request)?;
    serde_json::to_writer(&mut response, &execute_admin_batch_in_process(&request))?;
    response.sync_all()?;
    Ok(())
}
