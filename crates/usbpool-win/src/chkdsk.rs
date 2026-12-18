use std::{
    collections::HashMap,
    mem::size_of,
    os::windows::process::CommandExt,
    path::PathBuf,
    process::{Command, Stdio},
    ptr::{null, null_mut},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use windows_sys::Win32::{
    Foundation::{GENERIC_READ, INVALID_HANDLE_VALUE},
    Globalization::{MultiByteToWideChar, CP_OEMCP},
    Storage::FileSystem::{CreateFileW, FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_EXISTING},
    System::{Ioctl::FSCTL_IS_VOLUME_DIRTY, Threading::CREATE_NO_WINDOW, IO::DeviceIoControl},
};

use crate::{
    volumes::ProtectionInventory,
    win::{powershell_with_timeout, wide, Handle},
    Result, WinError,
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct VolumeHealthStatus {
    pub volume_guid: String,
    pub dirty_bit: Option<bool>,
    pub health_status: Option<u16>,
    pub operational_status: Vec<u16>,
    pub needs_chkdsk: bool,
    pub reason_code: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChkdskReport {
    pub volume_guid: String,
    pub target: String,
    pub exit_code: i32,
    pub succeeded: bool,
    pub repaired: bool,
    pub output_summary: String,
}

pub fn normalize_volume_guid(guid: &str) -> String {
    format!("{}\\", guid.trim().trim_end_matches('\\').to_lowercase())
}

pub fn normalize_chkdsk_target(volume_guid: &str) -> Result<String> {
    const PREFIX: &str = r"\\?\Volume{";
    let target = volume_guid.strip_suffix('\\').unwrap_or(volume_guid);
    let valid = target
        .get(..PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(PREFIX))
        && target[PREFIX.len()..]
            .strip_suffix('}')
            .is_some_and(|guid| guid.len() == 36 && uuid::Uuid::parse_str(guid).is_ok());
    if !valid {
        return Err(WinError::InvalidInput(format!(
            "expected a Windows volume GUID, got {volume_guid:?}"
        )));
    }
    Ok(target.to_owned())
}

pub fn classify_volume_health(
    dirty_bit: Option<bool>,
    health_status: Option<u16>,
    operational_status: &[u16],
) -> (bool, Option<String>) {
    let reason = if dirty_bit == Some(true) {
        "dirty_bit"
    } else if operational_status.contains(&53266) {
        "full_repair_needed"
    } else if operational_status.contains(&53265) {
        "spot_fix_needed"
    } else if operational_status.contains(&53264) {
        "scan_needed"
    } else {
        match health_status {
            Some(2) => "unhealthy",
            Some(1) => "warning",
            _ => return (false, None),
        }
    };
    (true, Some(reason.into()))
}

pub fn decode_chkdsk_exit_code(code: i32) -> (bool, bool) {
    match code {
        0 => (true, false),
        1 | 2 => (true, true),
        _ => (false, false),
    }
}

fn summarize_chkdsk_output(text: &str, max_chars: usize) -> String {
    let normalized = text.replace('\r', "\n");
    let lines: Vec<_> = normalized
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    let summary = lines.join("\n");
    let start = summary
        .char_indices()
        .rev()
        .nth(max_chars)
        .map_or(0, |(index, ch)| index + ch.len_utf8());
    summary[start..].to_owned()
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Win32Volume {
    #[serde(rename = "DeviceID")]
    device_id: Option<String>,
    dirty_bit_set: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct MsftVolume {
    path: Option<String>,
    health_status: Option<u16>,
    operational_status: Vec<u16>,
}

#[derive(Deserialize)]
struct CimVolumes {
    win32: Vec<Win32Volume>,
    msft: Vec<MsftVolume>,
}

pub fn inspect_volume_health(volume_guids: &[String]) -> Result<Vec<VolumeHealthStatus>> {
    if volume_guids.is_empty() {
        return Ok(Vec::new());
    }
    let script = r#"
$win32Error = $null
$msftError = $null
try {
    $win32 = @(Get-CimInstance -ClassName Win32_Volume -Property DeviceID,DirtyBitSet |
        Select-Object DeviceID,DirtyBitSet)
} catch { $win32Error = $_; $win32 = @() }
try {
    $msft = @(Get-CimInstance -Namespace root/Microsoft/Windows/Storage -ClassName MSFT_Volume -Property Path,HealthStatus,OperationalStatus |
        ForEach-Object {
            @{ Path = $_.Path; HealthStatus = $_.HealthStatus
               OperationalStatus = @($_.OperationalStatus | Where-Object { $null -ne $_ }) }
        })
} catch { $msftError = $_; $msft = @() }
if ($win32Error -and $msftError) { throw "Win32_Volume: $win32Error; MSFT_Volume: $msftError" }
@{ win32 = @($win32); msft = @($msft) } | ConvertTo-Json -Depth 4 -Compress
"#;
    let output = powershell_with_timeout(script, &[], Duration::from_secs(12))?;
    let volumes: CimVolumes = serde_json::from_str(&output)?;
    let dirty_bits: HashMap<_, _> = volumes
        .win32
        .iter()
        .filter_map(|volume| {
            Some((
                normalize_volume_guid(volume.device_id.as_deref()?),
                volume.dirty_bit_set?,
            ))
        })
        .collect();
    let storage_health: HashMap<_, _> = volumes
        .msft
        .iter()
        .filter_map(|volume| Some((normalize_volume_guid(volume.path.as_deref()?), volume)))
        .collect();
    let elevated = crate::admin::is_elevated();
    Ok(volume_guids
        .iter()
        .map(|guid| {
            let volume_guid = normalize_volume_guid(guid);
            let dirty_bit = dirty_bits.get(&volume_guid).copied().or_else(|| {
                if elevated {
                    query_dirty_bit(&volume_guid)
                } else {
                    None
                }
            });
            let storage = storage_health.get(&volume_guid);
            let health_status = storage.and_then(|volume| volume.health_status);
            let operational_status =
                storage.map_or_else(Vec::new, |volume| volume.operational_status.clone());
            let (needs_chkdsk, reason_code) =
                classify_volume_health(dirty_bit, health_status, &operational_status);
            VolumeHealthStatus {
                volume_guid,
                dirty_bit,
                health_status,
                operational_status,
                needs_chkdsk,
                reason_code,
            }
        })
        .collect())
}

fn query_dirty_bit(volume_guid: &str) -> Option<bool> {
    let target = wide(normalize_chkdsk_target(volume_guid).ok()?);
    let handle = unsafe {
        CreateFileW(
            target.as_ptr(),
            GENERIC_READ,
            FILE_SHARE_READ | FILE_SHARE_WRITE,
            null(),
            OPEN_EXISTING,
            0,
            null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return None;
    }
    let handle = Handle(handle);
    let mut flags = 0u32;
    let mut returned = 0;
    let size = size_of::<u32>() as u32;
    let ok = unsafe {
        DeviceIoControl(
            handle.0,
            FSCTL_IS_VOLUME_DIRTY,
            null(),
            0,
            (&mut flags as *mut u32).cast(),
            size,
            &mut returned,
            null_mut(),
        )
    };
    (ok != 0 && returned == size).then_some(flags & 1 != 0)
}

#[allow(private_interfaces)] // Only the admin dispatcher can supply the internal inventory.
pub fn repair_volume_chkdsk_with_inventory(
    volume_guid: &str,
    inventory: &ProtectionInventory,
    on_progress: &mut dyn FnMut(&str),
) -> Result<ChkdskReport> {
    let volume = crate::volumes::volume_for_change_with_inventory(volume_guid, inventory)?;
    if !volume.has_media {
        return Err(WinError::VolumeNotFound(volume_guid.to_owned()));
    }
    volume.ensure_mutable()?;
    let target = normalize_chkdsk_target(&volume.volume_guid)?;
    on_progress(&format!("chkdsk:{}", volume.volume_guid));
    let exe = std::env::var_os("SystemRoot").map_or_else(
        || PathBuf::from("chkdsk.exe"),
        |root| PathBuf::from(root).join(r"System32\chkdsk.exe"),
    );
    let output = Command::new(exe)
        .args([target.as_str(), "/f", "/x"])
        .creation_flags(CREATE_NO_WINDOW)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()?;
    let exit_code = output.status.code().unwrap_or(-1);
    let (succeeded, repaired) = decode_chkdsk_exit_code(exit_code);
    let mut bytes = output.stdout;
    if !output.stderr.is_empty() {
        bytes.push(b'\n');
        bytes.extend(output.stderr);
    }
    let text = String::from_utf8(bytes).unwrap_or_else(|error| {
        let bytes = error.as_bytes();
        decode_oem(bytes).unwrap_or_else(|| String::from_utf8_lossy(bytes).into_owned())
    });
    Ok(ChkdskReport {
        volume_guid: volume.volume_guid,
        target,
        exit_code,
        succeeded,
        repaired,
        output_summary: summarize_chkdsk_output(&text, 2000),
    })
}

fn decode_oem(bytes: &[u8]) -> Option<String> {
    let len = i32::try_from(bytes.len()).ok()?;
    let size = unsafe { MultiByteToWideChar(CP_OEMCP, 0, bytes.as_ptr(), len, null_mut(), 0) };
    if size <= 0 {
        return None;
    }
    let mut wide = vec![0; size as usize];
    let written =
        unsafe { MultiByteToWideChar(CP_OEMCP, 0, bytes.as_ptr(), len, wide.as_mut_ptr(), size) };
    (written == size).then(|| String::from_utf16_lossy(&wide))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chkdsk_target_accepts_only_volume_guids() {
        let target = r"\\?\VoLuMe{88ca39c6-92ed-419b-9190-091f359f8caf}";
        assert_eq!(normalize_chkdsk_target(target).unwrap(), target);
        assert_eq!(
            normalize_chkdsk_target(&format!("{target}\\")).unwrap(),
            target
        );
        let normalized = normalize_volume_guid(&format!(" {target} "));
        assert_eq!(normalized, format!("{}\\", target.to_lowercase()));
        for invalid in [
            r"C:",
            r"\\?\Volume{}",
            r"\\?\Volume{invalid}",
            r"\\?\Volume{abc} /r",
            &format!("{target}\\folder"),
            &format!("{target}\\\\"),
        ] {
            assert!(matches!(
                normalize_chkdsk_target(invalid),
                Err(WinError::InvalidInput(_))
            ));
        }
    }

    #[test]
    fn chkdsk_health_classification_prioritizes_repair_codes() {
        for (dirty, health, operational, expected) in [
            (
                Some(true),
                Some(2),
                &[53264, 53265, 53266][..],
                Some("dirty_bit"),
            ),
            (
                Some(false),
                Some(2),
                &[53264, 53265, 53266][..],
                Some("full_repair_needed"),
            ),
            (None, Some(2), &[53264, 53265][..], Some("spot_fix_needed")),
            (None, Some(2), &[53264][..], Some("scan_needed")),
            (None, Some(2), &[][..], Some("unhealthy")),
            (None, Some(1), &[][..], Some("warning")),
            (Some(false), Some(0), &[2][..], None),
            (None, None, &[][..], None),
        ] {
            assert_eq!(
                classify_volume_health(dirty, health, operational),
                (expected.is_some(), expected.map(str::to_owned))
            );
        }
    }

    #[test]
    fn chkdsk_exit_codes_distinguish_clean_repaired_and_failed() {
        assert_eq!(decode_chkdsk_exit_code(0), (true, false));
        for code in [1, 2] {
            assert_eq!(decode_chkdsk_exit_code(code), (true, true));
        }
        for code in [-1, 3, 4] {
            assert_eq!(decode_chkdsk_exit_code(code), (false, false));
        }
    }

    #[test]
    fn chkdsk_output_keeps_the_tail_on_character_boundaries() {
        let text = "Scanning\r\n\r\n \rCompleted\r\n검사 완료\r\n";
        assert_eq!(
            summarize_chkdsk_output(text, 256),
            "Scanning\nCompleted\n검사 완료"
        );
        assert_eq!(summarize_chkdsk_output(text, 5), "검사 완료");
        assert_eq!(summarize_chkdsk_output(text, 0), "");
    }
}
