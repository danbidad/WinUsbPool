use std::{
    cell::OnceCell,
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Write},
    mem,
    os::windows::{fs::OpenOptionsExt, io::AsRawHandle},
    path::{Path, PathBuf},
    ptr::null_mut,
    sync::atomic::AtomicBool,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use uuid::Uuid;
use windows_sys::Win32::{
    Foundation::{ERROR_CANCELLED, WAIT_OBJECT_0, WAIT_TIMEOUT},
    Security::{GetTokenInformation, TokenElevation, TOKEN_ELEVATION, TOKEN_QUERY},
    Storage::FileSystem::{
        GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_DIRECTORY,
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
        FILE_SHARE_READ, FILE_SHARE_WRITE,
    },
    System::Threading::{
        GetCurrentProcess, GetExitCodeProcess, OpenProcessToken, TerminateProcess, WaitForSingleObject,
    },
    UI::{
        Shell::{ShellExecuteExW, SEE_MASK_NOASYNC, SEE_MASK_NOCLOSEPROCESS, SHELLEXECUTEINFOW},
        WindowsAndMessaging::SW_HIDE,
    },
};

use crate::{
    backup::{clear_user_data, inspect_data_for_fingerprint, UserDataCounts},
    chkdsk::{repair_volume_chkdsk_with_inventory, ChkdskReport},
    mount_ops::{
        format_volume_exfat_with_inventory_progress, merge_disk_to_single_exfat_with_inventory_progress,
        mount_volume_to_folder_with_inventory, restore_volume_drive_letter_with_inventory,
        validate_exfat_format, validate_format_exfat_with_inventory,
        validate_merge_disk_with_inventory, MountSwitchResult,
    },
    protection::{apply_protection, inspect_protection, ProtectionApplyReport, ProtectionStatus},
    volumes::{ensure_storage_paths_outside, volume_for_change_with_inventory, ProtectionInventory},
    win::{ok, wide, with_powershell_deadline, Handle, QuietVolumes},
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expected_fingerprint: Option<String>,
        #[serde(default)]
        storage_paths: Vec<PathBuf>,
    },
    FormatReviewed {
        target: ReviewedVolume,
        label: String,
        cluster_bytes: u32,
    },
    MergeDiskExfat {
        target: ReviewedDisk,
        label: String,
        cluster_bytes: u32,
    },
    ClearExfat {
        target: ReviewedVolume,
    },
    ApplyProtection {
        backend_paths: Vec<PathBuf>,
    },
    InspectProtection {
        backend_paths: Vec<PathBuf>,
    },
    RepairVolumeChkdsk {
        volume_guid: String,
    },
}

impl AdminOp {
    fn is_destructive(&self) -> bool {
        matches!(
            self,
            Self::FormatReviewed { .. }
                | Self::FormatExfat { .. }
                | Self::MergeDiskExfat { .. }
                | Self::ClearExfat { .. }
        )
    }

    fn preflight(&self, inventory: &ProtectionInventory) -> Result<()> {
        let _quiet = QuietVolumes::new()?;
        match self {
            Self::FormatReviewed {
                target,
                label,
                cluster_bytes,
            } => {
                validate_exfat_format(label, *cluster_bytes)?;
                target.validate_format(inventory).map(drop)
            }
            Self::FormatExfat {
                volume_guid,
                label,
                cluster_bytes,
                expected_data,
                expected_fingerprint,
                storage_paths,
            } => validate_format_exfat_with_inventory(
                volume_guid,
                label,
                *cluster_bytes,
                storage_paths,
                *expected_data,
                expected_fingerprint.as_deref(),
                inventory,
            )
            .map(drop),
            Self::MergeDiskExfat {
                target,
                label,
                cluster_bytes,
            } => validate_merge_disk_with_inventory(target, label, *cluster_bytes, inventory)
                .map(drop),
            Self::ClearExfat { target } => {
                target.validate_target(true, inventory)?;
                target.validate_fingerprint().map(drop)
            }
            _ => Ok(()),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReviewedVolume {
    pub volume_guid: String,
    pub fingerprint: String,
    pub storage_paths: Vec<PathBuf>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReviewedDiskVolume {
    pub volume_guid: String,
    pub readable: bool,
    pub expected_data: Option<UserDataCounts>,
    pub expected_fingerprint: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReviewedDisk {
    pub disk_number: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_path: Option<String>,
    pub volumes: Vec<ReviewedDiskVolume>,
    pub storage_paths: Vec<PathBuf>,
}

impl ReviewedVolume {
    fn validate_target(&self, clear: bool, inventory: &ProtectionInventory) -> Result<()> {
        let volume = volume_for_change_with_inventory(&self.volume_guid, inventory)?;
        if !volume.has_media {
            return Err(WinError::VolumeNotFound(self.volume_guid.clone()));
        }
        volume.ensure_formattable()?;
        if clear && !volume.filesystem.eq_ignore_ascii_case("exfat") {
            return Err(WinError::InvalidInput(
                "Data deletion requires an exFAT volume".into(),
            ));
        }
        ensure_storage_paths_outside(&[volume], &self.storage_paths)
    }

    fn validate_format(&self, inventory: &ProtectionInventory) -> Result<UserDataCounts> {
        self.validate_target(false, inventory)?;
        self.validate_fingerprint()
    }

    fn validate_fingerprint(&self) -> Result<UserDataCounts> {
        let report = inspect_data_for_fingerprint(
            Path::new(&self.volume_guid),
            &AtomicBool::new(false),
            &self.fingerprint,
        )?;
        if !report.matches_fingerprint(&self.fingerprint) || report.has_usbpool_dir {
            return Err(WinError::CommandFailed(
                "The volume data changed or contains pool storage. Inspect it again before continuing.".into(),
            ));
        }
        Ok(report.user_data_counts())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AdminBatchRequest {
    pub operations: Vec<AdminOp>,
}

impl AdminBatchRequest {
    pub fn timeout(&self) -> Duration {
        let repairs = self
            .operations
            .iter()
            .filter(|op| matches!(op, AdminOp::RepairVolumeChkdsk { .. }))
            .count();
        Duration::from_secs(ADMIN_HELPER_TIMEOUT.as_secs() * (repairs as u64).clamp(1, 8))
    }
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
    MergeDiskExfat,
    ClearExfat,
    ApplyProtection(ProtectionApplyReport),
    InspectProtection(ProtectionStatus),
    RepairVolumeChkdsk(ChkdskReport),
    Skipped(String),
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
    execute_admin_batch_with_progress(request, &mut |_| {})
}

fn execute_admin_batch_with_progress(
    request: &AdminBatchRequest,
    on_progress: &mut dyn FnMut(&str),
) -> AdminBatchResponse {
    execute_admin_batch_with_inventory_progress(request, ProtectionInventory::read, on_progress)
}

#[cfg(test)]
fn execute_admin_batch_with_inventory(
    request: &AdminBatchRequest,
    read_inventory: impl Fn() -> ProtectionInventory,
) -> AdminBatchResponse {
    execute_admin_batch_with_inventory_progress(request, read_inventory, &mut |_| {})
}

fn execute_admin_batch_with_inventory_progress(
    request: &AdminBatchRequest,
    read_inventory: impl Fn() -> ProtectionInventory,
    on_progress: &mut dyn FnMut(&str),
) -> AdminBatchResponse {
    let inventory = OnceCell::new();
    let inventory = || inventory.get_or_init(&read_inventory);
    let mut destructive = request.operations.iter().filter(|op| op.is_destructive());
    // A single destructive operation validates during execution and reports its own error.
    let mut stopped = if destructive.clone().count() > 1 {
        destructive
            .find_map(|op| op.preflight(inventory()).err())
            .map(|error| format!("Volume checks failed before any changes: {error}"))
    } else {
        None
    };
    let results = request
        .operations
        .iter()
        .map(|op| {
            if let Some(error) = &stopped {
                return AdminOpResult::Skipped(error.clone());
            }
            let result = match op {
                AdminOp::MountToFolder {
                    volume_guid,
                    folder,
                } => mount_volume_to_folder_with_inventory(volume_guid, folder, inventory())
                    .map(AdminOpResult::MountToFolder),
                AdminOp::RestoreDriveLetter {
                    volume_guid,
                    preferred_letter,
                    managed_mount_root,
                } => restore_volume_drive_letter_with_inventory(
                    volume_guid,
                    *preferred_letter,
                    managed_mount_root,
                    inventory(),
                )
                .map(AdminOpResult::RestoreDriveLetter),
                AdminOp::FormatExfat {
                    volume_guid,
                    label,
                    cluster_bytes,
                    expected_data,
                    expected_fingerprint,
                    storage_paths,
                } => {
                    on_progress("verify_target");
                    format_volume_exfat_with_inventory_progress(
                        volume_guid,
                        label,
                        *cluster_bytes,
                        storage_paths,
                        *expected_data,
                        expected_fingerprint.as_deref(),
                        inventory(),
                        on_progress,
                    )
                    .map(|()| AdminOpResult::FormatExfat)
                }
                AdminOp::FormatReviewed {
                    target,
                    label,
                    cluster_bytes,
                } => {
                    on_progress("verify_target");
                    target
                        .validate_format(inventory())
                        .and_then(|counts| {
                            format_volume_exfat_with_inventory_progress(
                                &target.volume_guid,
                                label,
                                *cluster_bytes,
                                &target.storage_paths,
                                Some(counts),
                                Some(&target.fingerprint),
                                inventory(),
                                on_progress,
                            )
                        })
                        .map(|()| AdminOpResult::FormatExfat)
                }
                AdminOp::MergeDiskExfat {
                    target,
                    label,
                    cluster_bytes,
                } => merge_disk_to_single_exfat_with_inventory_progress(
                    target,
                    label,
                    *cluster_bytes,
                    inventory(),
                    on_progress,
                )
                .map(|()| AdminOpResult::MergeDiskExfat),
                AdminOp::ClearExfat { target } => {
                    on_progress("verify_target");
                    target
                        .validate_target(true, inventory())
                        .and_then(|()| {
                            on_progress("clear_volume");
                            clear_user_data(Path::new(&target.volume_guid), &target.fingerprint)
                        })
                        .map(|()| AdminOpResult::ClearExfat)
                }
                AdminOp::ApplyProtection { backend_paths } => {
                    apply_protection(backend_paths).map(AdminOpResult::ApplyProtection)
                }
                AdminOp::InspectProtection { backend_paths } => {
                    inspect_protection(backend_paths).map(AdminOpResult::InspectProtection)
                }
                AdminOp::RepairVolumeChkdsk { volume_guid } => {
                    repair_volume_chkdsk_with_inventory(volume_guid, inventory(), on_progress)
                        .map(AdminOpResult::RepairVolumeChkdsk)
                }
            };
            if let Err(error) = &result {
                if op.is_destructive() || matches!(op, AdminOp::MountToFolder { .. }) {
                    stopped = Some(format!("Skipped after a previous step failed: {error}"));
                }
            }
            result.unwrap_or_else(|error| AdminOpResult::Error(error.to_string()))
        })
        .collect();
    AdminBatchResponse { results }
}

const REQUEST: &str = "request.json";
const RESPONSE: &str = "response.json";
const MAX_REQUEST_BYTES: u64 = 1024 * 1024;
#[doc(hidden)]
pub const ADMIN_HELPER_TIMEOUT: Duration = Duration::from_secs(960);

pub fn admin_request_timeout(request_path: &Path) -> Duration {
    fs::read(request_path)
        .ok()
        .and_then(|data| serde_json::from_slice::<AdminBatchRequest>(&data).ok())
        .map_or(ADMIN_HELPER_TIMEOUT, |request| request.timeout())
}

#[cfg(test)]
#[test]
fn chkdsk_request_timeout_scales_and_is_capped() {
    let path = tempfile::tempdir().unwrap();
    let request_path = path.path().join("request.json");
    for (repairs, minutes) in [(0, 16), (1, 16), (3, 48), (8, 128), (9, 128)] {
        let mut operations = vec![AdminOp::InspectProtection { backend_paths: Vec::new() }];
        operations.extend((0..repairs).map(|_| AdminOp::RepairVolumeChkdsk {
            volume_guid: String::new(),
        }));
        let request = AdminBatchRequest { operations };
        let expected = Duration::from_secs(minutes * 60);
        assert_eq!(request.timeout(), expected);
        fs::write(&request_path, serde_json::to_vec(&request).unwrap()).unwrap();
        assert_eq!(admin_request_timeout(&request_path), expected);
    }
    fs::write(&request_path, b"malformed JSON").unwrap();
    assert_eq!(admin_request_timeout(&request_path), ADMIN_HELPER_TIMEOUT);
}
#[doc(hidden)]
pub const ADMIN_HELPER_TIMEOUT_EXIT_CODE: u32 = 124;

struct ExchangeDir(PathBuf);
impl ExchangeDir {
    const PROGRESS: &str = "progress.log";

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
        let _ = fs::remove_file(self.0.join(Self::PROGRESS));
        let _ = fs::remove_dir(&self.0);
    }
}

pub fn run_admin_batch(
    helper_exe: &Path,
    request: &AdminBatchRequest,
) -> Result<AdminBatchResponse> {
    // Keep the legacy argument list for CLI helpers that only accept the two exchange paths.
    run_admin_batch_inner(helper_exe, request, None)
}

pub fn run_admin_batch_with_progress(
    helper_exe: &Path,
    request: &AdminBatchRequest,
    on_progress: &mut dyn FnMut(&str),
) -> Result<AdminBatchResponse> {
    run_admin_batch_inner(helper_exe, request, Some(on_progress))
}

fn run_admin_batch_inner(
    helper_exe: &Path,
    request: &AdminBatchRequest,
    on_progress: Option<&mut dyn FnMut(&str)>,
) -> Result<AdminBatchResponse> {
    let relay_progress = on_progress.is_some();
    let mut ignore = |_: &str| {};
    let on_progress = on_progress.unwrap_or(&mut ignore);
    if is_elevated() {
        return Ok(execute_admin_batch_with_progress(request, on_progress));
    }
    let helper_exe = std::path::absolute(helper_exe)?;
    let exchange = ExchangeDir::new()?;
    let request_path = exchange.0.join(REQUEST);
    let response_path = exchange.0.join(RESPONSE);
    let progress_path = exchange.0.join(ExchangeDir::PROGRESS);
    let mut request_lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .share_mode(FILE_SHARE_READ)
        .open(&request_path)?;
    serde_json::to_writer(&mut request_lock, request)?;
    request_lock.flush()?;
    request_lock.sync_all()?;

    let mut args = OsString::from("__admin-helper --request \"");
    args.push(&request_path);
    args.push("\" --response \"");
    args.push(&response_path);
    args.push("\"");
    if relay_progress {
        args.push(" --progress \"");
        args.push(&progress_path);
        args.push("\"");
    }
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
    on_progress("uac_wait");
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
    let timeout = request.timeout();
    let started = Instant::now();
    let mut progress = ProgressReader::default();
    let mut read_progress = relay_progress;
    loop {
        let wait = unsafe { WaitForSingleObject(helper.0, 200) };
        if wait != WAIT_OBJECT_0 && wait != WAIT_TIMEOUT {
            return Err(io::Error::last_os_error().into());
        }
        if read_progress && progress.poll(&progress_path, on_progress).is_err() {
            on_progress("progress_unavailable");
            read_progress = false;
        }
        if wait == WAIT_OBJECT_0 {
            break;
        }
        if started.elapsed() >= timeout + Duration::from_secs(5) {
            // The elevated GUI helper also has its own deadline in case this handle cannot terminate it.
            if unsafe { TerminateProcess(helper.0, ADMIN_HELPER_TIMEOUT_EXIT_CODE) } != 0 {
                unsafe { WaitForSingleObject(helper.0, 200) };
            }
            return Err(admin_helper_timeout(timeout));
        }
    }
    let mut exit_code = 0;
    ok(unsafe { GetExitCodeProcess(helper.0, &mut exit_code) })?;
    if exit_code == ADMIN_HELPER_TIMEOUT_EXIT_CODE {
        return Err(admin_helper_timeout(timeout));
    }
    if exit_code != 0 {
        return Err(WinError::CommandFailed(format!(
            "elevated helper exited with code {exit_code}"
        )));
    }
    let response = OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(&response_path)?;
    verify_exchange_file(&response, false)?;
    Ok(serde_json::from_reader(response)?)
}

fn admin_helper_timeout(timeout: Duration) -> WinError {
    WinError::CommandFailed(format!(
        "elevated helper timed out after {} seconds",
        timeout.as_secs()
    ))
}

#[derive(Default)]
struct ProgressReader {
    file: Option<BufReader<File>>,
    line: Vec<u8>,
}

impl ProgressReader {
    fn poll(&mut self, path: &Path, on_progress: &mut dyn FnMut(&str)) -> Result<()> {
        if self.file.is_none() {
            let file = match OpenOptions::new()
                .read(true)
                .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
                .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
                .open(path)
            {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error.into()),
            };
            verify_exchange_file(&file, false)?;
            self.file = Some(BufReader::new(file));
        }
        let file = self.file.as_mut().expect("opened progress log");
        while file.read_until(b'\n', &mut self.line)? != 0 {
            if self.line.ends_with(b"\n") {
                on_progress(String::from_utf8_lossy(&self.line).trim_end());
                self.line.clear();
            }
        }
        Ok(())
    }
}

#[doc(hidden)]
pub fn execute_admin_helper(request_path: &Path, response_path: &Path) -> Result<()> {
    execute_admin_helper_with_progress(request_path, response_path, None)
}

#[doc(hidden)]
pub fn execute_admin_helper_with_progress(
    request_path: &Path,
    response_path: &Path,
    progress_path: Option<&Path>,
) -> Result<()> {
    let started = Instant::now();
    if !is_elevated() {
        return Err(WinError::InvalidInput(
            "the admin helper requires elevation".into(),
        ));
    }
    let (_parent, request, mut response) =
        open_and_verify_exchange_files(request_path, response_path)?;
    let mut progress = progress_path
        .map(|path| open_progress_file(request_path, path))
        .transpose()?;
    let request: AdminBatchRequest = serde_json::from_reader(request)?;
    let deadline = started + request.timeout() - Duration::from_secs(2);
    let response_data = with_powershell_deadline(deadline, || {
        execute_admin_batch_with_progress(&request, &mut |step| {
            if let Some(file) = &mut progress {
                if writeln!(file, "{step}")
                    .and_then(|()| file.flush())
                    .is_err()
                {
                    progress = None;
                }
            }
        })
    });
    serde_json::to_writer(&mut response, &response_data)?;
    response.sync_all()?;
    Ok(())
}

fn open_progress_file(request_path: &Path, progress_path: &Path) -> Result<File> {
    // The caller holds the verified exchange directory open while validating and writing this file.
    if progress_path.parent() != request_path.parent()
        || progress_path
            .file_name()
            .is_none_or(|name| name != ExchangeDir::PROGRESS)
    {
        return Err(WinError::InvalidInput("invalid UAC progress path".into()));
    }
    let file = OpenOptions::new()
        .append(true)
        .create_new(true)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(progress_path)?;
    verify_exchange_file(&file, false)?;
    Ok(file)
}

fn open_and_verify_exchange_files(
    request_path: &Path,
    response_path: &Path,
) -> Result<(File, File, File)> {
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
    let parent = OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(request_path.parent().expect("validated exchange directory"))?;
    verify_exchange_file(&parent, true)?;

    let request = OpenOptions::new()
        .read(true)
        // Allow the caller's existing writer handle. Its share mode blocks other writers.
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(request_path)?;
    let info = verify_exchange_file(&request, false)?;
    let size = (u64::from(info.nFileSizeHigh) << 32) | u64::from(info.nFileSizeLow);
    if size > MAX_REQUEST_BYTES {
        return Err(WinError::InvalidInput(
            "UAC exchange request exceeds 1 MiB".into(),
        ));
    }

    let response = OpenOptions::new()
        .write(true)
        .create_new(true)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(response_path)?;
    verify_exchange_file(&response, false)?;
    Ok((parent, request, response))
}

fn verify_exchange_file(file: &File, directory: bool) -> Result<BY_HANDLE_FILE_INFORMATION> {
    let mut info = BY_HANDLE_FILE_INFORMATION::default();
    ok(unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) })?;
    let flags = info.dwFileAttributes;
    if flags & FILE_ATTRIBUTE_REPARSE_POINT != 0
        || (flags & FILE_ATTRIBUTE_DIRECTORY != 0) != directory
        || (!directory && info.nNumberOfLinks != 1)
    {
        return Err(WinError::InvalidInput("invalid UAC exchange files".into()));
    }
    Ok(info)
}

#[cfg(test)]
#[path = "../tests/phase3b/admin_safety.rs"]
mod admin_safety_tests;
