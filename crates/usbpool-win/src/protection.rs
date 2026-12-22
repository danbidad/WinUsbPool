use std::{
    ffi::OsStr,
    fs, io,
    path::{Component, Path, PathBuf, Prefix},
};

use serde::{Deserialize, Serialize};
use usbpool_core::config::APP_DATA_DIR;
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NOT_CONTENT_INDEXED, FILE_ATTRIBUTE_REPARSE_POINT,
};

use crate::{
    admin::is_elevated,
    search::CrawlScope,
    volumes::app_root,
    win::{
        attributes, clear_ntfs_compression, existing_ancestor, is_ntfs_compressed, powershell,
        set_not_indexed,
    },
    Result, WinError,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AntivirusProductInfo {
    pub display_name: String,
    pub product_state: u32,
    pub active: bool,
    pub is_defender: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BackendProtectionStatus {
    pub path: PathBuf,
    pub not_content_indexed: Option<bool>,
    pub defender_excluded: Option<bool>,
    pub search_excluded: Option<bool>,
    #[serde(default)]
    pub ntfs_compressed: Option<bool>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProtectionStatus {
    pub antivirus_products: Vec<AntivirusProductInfo>,
    pub third_party_antivirus_active: Option<bool>,
    pub antivirus_error: Option<String>,
    pub defender_enabled: Option<bool>,
    pub defender_realtime_enabled: Option<bool>,
    pub defender_mode: Option<String>,
    pub defender_exclusions_readable: bool,
    pub defender_error: Option<String>,
    pub backend_paths: Vec<BackendProtectionStatus>,
    #[serde(default)]
    pub search_enabled: Option<bool>,
    pub search_error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProtectionApplyReport {
    pub backend_paths: Vec<PathBuf>,
    pub defender_verified: bool,
    pub search_error: Option<String>,
    #[serde(default)]
    pub compression_error: Option<String>,
}

pub fn default_meta_root() -> PathBuf {
    app_root().join("pools")
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct RawProduct {
    display_name: String,
    product_state: u32,
}

#[derive(Deserialize)]
struct DefenderStatus {
    enabled: Option<bool>,
    realtime: Option<bool>,
    mode: Option<String>,
    exclusions: Vec<String>,
    exclusions_hidden: bool,
    status_error: Option<String>,
    preference_error: Option<String>,
}

fn normalize_defender_status(report: &mut DefenderStatus, elevated: bool) -> bool {
    if report
        .exclusions
        .iter()
        .any(|entry| entry.trim().to_ascii_lowercase().starts_with("n/a:"))
    {
        report.exclusions_hidden = true;
        report.exclusions.clear();
    }
    report.preference_error.is_none()
        && !report.exclusions_hidden
        && (elevated || !report.exclusions.is_empty())
}

pub fn inspect_protection(backend_paths: &[PathBuf]) -> Result<ProtectionStatus> {
    let antivirus = powershell(r"
        $products = @(Get-CimInstance -Namespace root/SecurityCenter2 -ClassName AntivirusProduct | Select-Object DisplayName,ProductState)
        ConvertTo-Json -InputObject $products -Compress
    ", &[]).and_then(|json| Ok(serde_json::from_str::<Vec<RawProduct>>(&json)?));
    let antivirus_error = antivirus.as_ref().err().map(ToString::to_string);
    let antivirus_products: Vec<_> = antivirus
        .unwrap_or_default()
        .into_iter()
        .map(|raw| {
            let name = raw.display_name.to_lowercase();
            AntivirusProductInfo {
                display_name: raw.display_name,
                product_state: raw.product_state,
                active: raw.product_state & 0xf000 == 0x1000,
                is_defender: name.contains("windows defender")
                    || name.contains("microsoft defender"),
            }
        })
        .collect();
    let third_party_antivirus_active = antivirus_error.is_none().then(|| {
        antivirus_products
            .iter()
            .any(|product| product.active && !product.is_defender)
    });

    let elevated = is_elevated();
    let defender = powershell(r"
        $report = @{ enabled=$null; realtime=$null; mode=$null; exclusions=@(); exclusions_hidden=$false; status_error=$null; preference_error=$null }
        try {
            $status = Get-MpComputerStatus
            $report.enabled = $status.AntivirusEnabled
            $report.realtime = $status.RealTimeProtectionEnabled
            $report.mode = $status.AMRunningMode
        } catch { $report.status_error = $_.Exception.Message }
        try {
            $report.exclusions = @((Get-MpPreference).ExclusionPath | Where-Object { $_ })
            $report.exclusions_hidden = @('HKLM:\SOFTWARE\Policies\Microsoft\Windows Defender', 'HKLM:\SOFTWARE\Microsoft\Windows Defender\Policy Manager') | ForEach-Object {
                $policy = Get-ItemProperty -LiteralPath $_ -ErrorAction SilentlyContinue
                if ($policy.HideExclusionsFromLocalAdmins -eq 1 -or ($env:USBPOOL_ELEVATED -eq '0' -and $policy.HideExclusionsFromLocalUsers -eq 1)) { $true }
            }
            $report.exclusions_hidden = [bool]$report.exclusions_hidden
            if ($report.exclusions | Where-Object { $_.Trim().ToLowerInvariant().StartsWith('n/a:') }) {
                $report.exclusions_hidden = $true
                $report.exclusions = @()
            }
        } catch { $report.preference_error = $_.Exception.Message }
        ConvertTo-Json -InputObject $report -Compress
    ", &[("USBPOOL_ELEVATED", OsStr::new(if elevated { "1" } else { "0" }))])
        .and_then(|json| Ok(serde_json::from_str::<DefenderStatus>(&json)?));
    let defender_error = match &defender {
        Ok(report) => report
            .status_error
            .as_ref()
            .or(report.preference_error.as_ref())
            .cloned(),
        Err(error) => Some(error.to_string()),
    };
    let mut defender = defender.ok();
    let defender_exclusions_readable = defender
        .as_mut()
        .is_some_and(|report| normalize_defender_status(report, elevated));
    let (search_enabled, scope) = match crate::search::is_search_running() {
        Ok(false) => (Some(false), Ok(None)),
        Ok(true) => (Some(true), CrawlScope::open().map(Some)),
        Err(error) => (None, Err(error)),
    };
    let mut search_error = scope.as_ref().err().map(ToString::to_string);
    let mut paths = Vec::with_capacity(backend_paths.len());
    for path in backend_paths {
        let path = std::path::absolute(path)?;
        let search_excluded = scope
            .as_ref()
            .ok()
            .and_then(Option::as_ref)
            .and_then(|scope| match scope.excluded(&path) {
                Ok(excluded) => Some(excluded),
                Err(error) => {
                    search_error.get_or_insert_with(|| error.to_string());
                    None
                }
            });
        paths.push(BackendProtectionStatus {
            not_content_indexed: attributes(&path)
                .ok()
                .map(|flags| flags & FILE_ATTRIBUTE_NOT_CONTENT_INDEXED != 0),
            defender_excluded: defender
                .as_ref()
                .filter(|_| defender_exclusions_readable)
                .map(|report| {
                    report
                        .exclusions
                        .iter()
                        .any(|item| path_covered(item, &path))
                }),
            search_excluded,
            ntfs_compressed: is_ntfs_compressed(&path).ok(),
            path,
        });
    }
    Ok(ProtectionStatus {
        antivirus_products,
        third_party_antivirus_active,
        antivirus_error,
        defender_enabled: defender.as_ref().and_then(|r| r.enabled),
        defender_realtime_enabled: defender.as_ref().and_then(|r| r.realtime),
        defender_mode: defender.and_then(|r| r.mode),
        defender_exclusions_readable,
        defender_error,
        backend_paths: paths,
        search_enabled,
        search_error,
    })
}

pub fn apply_protection(backend_paths: &[PathBuf]) -> Result<ProtectionApplyReport> {
    // Validate every path before making any configuration or filesystem change.
    let mut paths = Vec::new();
    for path in backend_paths {
        let path = validate_backend_path(path)?;
        if !paths
            .iter()
            .any(|existing: &PathBuf| same_path(&existing.to_string_lossy(), &path))
        {
            paths.push(path);
        }
    }
    if paths.is_empty() {
        return Err(WinError::InvalidInput(
            "specify at least one backend folder".into(),
        ));
    }
    let mut compression_errors = Vec::new();
    for path in &paths {
        fs::create_dir_all(path)?;
        validate_backend_path(path)?;
        set_not_indexed(path)?;
        if let Err(error) = clear_ntfs_compression(path) {
            compression_errors.push(error.to_string());
        }
    }
    let json = serde_json::to_string(&paths)?;
    powershell(
        r"
        [string[]]$paths = ConvertFrom-Json -InputObject $env:USBPOOL_BACKENDS
        $configured = @((Get-MpPreference).ExclusionPath)
        foreach ($path in $paths) {
            if ($configured -notcontains $path) { Add-MpPreference -ExclusionPath $path }
        }
        $configured = @((Get-MpPreference).ExclusionPath)
        foreach ($path in $paths) {
            if ($configured -notcontains $path) { throw ('Defender did not report the exclusion for ' + $path) }
        }
    ",
        &[("USBPOOL_BACKENDS", OsStr::new(&json))],
    )?;

    let search_error = match crate::search::is_search_running() {
        Ok(false) => None,
        Ok(true) => CrawlScope::open()
            .and_then(|scope| scope.exclude(&paths))
            .err()
            .map(|error| error.to_string()),
        Err(error) => Some(error.to_string()),
    };
    Ok(ProtectionApplyReport {
        backend_paths: paths,
        defender_verified: true,
        search_error,
        compression_error: (!compression_errors.is_empty()).then(|| compression_errors.join(" / ")),
    })
}

fn same_path(value: &str, path: &Path) -> bool {
    value.trim_end_matches(['\\', '/']).to_lowercase()
        == path
            .to_string_lossy()
            .trim_end_matches(['\\', '/'])
            .to_lowercase()
}

fn path_covered(exclusion: &str, target: &Path) -> bool {
    let base = exclusion.trim_end_matches(['\\', '/']).to_lowercase();
    let candidate = target
        .to_string_lossy()
        .trim_end_matches(['\\', '/'])
        .to_lowercase();
    if base.is_empty() {
        return false;
    }
    candidate == base
        || candidate
            .strip_prefix(&base)
            .is_some_and(|rest| rest.starts_with('\\') || rest.starts_with('/'))
}

fn validate_backend_path(path: &Path) -> Result<PathBuf> {
    let path = std::path::absolute(path)?;
    let invalid = || {
        WinError::InvalidInput(format!(
            "expected a specific local backend subfolder: {}",
            path.display()
        ))
    };
    let mut components = path.components();
    if !matches!(components.next(), Some(Component::Prefix(prefix)) if matches!(prefix.kind(), Prefix::Disk(_)))
        || components.next() != Some(Component::RootDir)
    {
        return Err(invalid());
    }
    let folders: Vec<_> = components.collect();
    if folders.is_empty()
        || folders.iter().any(|c| match c {
            Component::Normal(name) => name.to_str().is_none_or(|name| {
                name.ends_with(['.', ' '])
                    || name
                        .chars()
                        .any(|ch| ch.is_control() || r#"*?%:"#.contains(ch))
            }),
            _ => true,
        })
    {
        return Err(invalid());
    }
    // Reject broad OS and account directories even if passed as an explicit option.
    if folders.len() == 1
        && !matches!(
            folders[0]
                .as_os_str()
                .to_str()
                .map(str::to_ascii_lowercase)
                .as_deref(),
            Some(APP_DATA_DIR | "usbpool" | "mounts" | "pools" | "meta")
        )
    {
        return Err(invalid());
    }
    let ancestor = existing_ancestor(&path)?;
    let canonical = fs::canonicalize(&ancestor)?;
    let expected = format!(r"\\?\{}", ancestor.display());
    if !same_path(&expected, &canonical) {
        return Err(invalid());
    }
    for existing in ancestor.ancestors() {
        let flags = attributes(existing)?;
        if flags & FILE_ATTRIBUTE_REPARSE_POINT != 0 || flags & FILE_ATTRIBUTE_DIRECTORY == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "backend path crosses a reparse point or file: {}",
                    existing.display()
                ),
            )
            .into());
        }
    }
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn defender_status(exclusions: &[&str]) -> DefenderStatus {
        DefenderStatus {
            enabled: Some(true),
            realtime: Some(true),
            mode: None,
            exclusions: exclusions.iter().map(|entry| (*entry).into()).collect(),
            exclusions_hidden: false,
            status_error: None,
            preference_error: None,
        }
    }

    #[test]
    fn defender_admin_sentinel_marks_exclusions_hidden_and_clears_paths() {
        // Defender can return a non-empty sentinel in place of the exclusion list.
        let mut report = defender_status(&["N/A: Must be an administrator to view exclusions"]);
        assert!(!normalize_defender_status(&mut report, false));
        assert!(report.exclusions_hidden);
        assert!(report.exclusions.is_empty());
    }

    #[test]
    fn defender_sentinel_in_a_mixed_list_is_unreadable_even_when_elevated() {
        let mut report = defender_status(&[r"C:\Storage\pools", "  n/A: Exclusions hidden "]);
        assert!(!normalize_defender_status(&mut report, true));
        assert!(report.exclusions_hidden);
        assert!(report.exclusions.is_empty());
    }

    #[test]
    fn defender_real_paths_are_readable_and_empty_lists_require_elevation() {
        let path = r"C:\Storage\pools";
        for elevated in [false, true] {
            let mut report = defender_status(&[path]);
            assert!(normalize_defender_status(&mut report, elevated));
            assert!(!report.exclusions_hidden);
            assert_eq!(report.exclusions, [path]);
        }

        let mut report = defender_status(&[]);
        assert!(!normalize_defender_status(&mut report, false));
        assert!(normalize_defender_status(&mut report, true));
    }
}

#[cfg(test)]
mod compression_serde_tests {
    use super::*;

    #[test]
    fn compression_fields_serialize_and_legacy_payloads_default_them() {
        let backend = BackendProtectionStatus {
            path: PathBuf::from(r"C:\usbpool\member"),
            not_content_indexed: Some(true),
            defender_excluded: Some(false),
            search_excluded: Some(true),
            ntfs_compressed: Some(true),
        };
        let backend_json = serde_json::to_value(&backend).unwrap();
        assert_eq!(backend_json["ntfs_compressed"], true);

        let report = ProtectionApplyReport {
            backend_paths: vec![backend.path.clone()],
            defender_verified: true,
            search_error: None,
            compression_error: Some("could not clear compression".into()),
        };
        let report_json = serde_json::to_value(&report).unwrap();
        assert_eq!(
            report_json["compression_error"],
            "could not clear compression"
        );

        let legacy_backend: BackendProtectionStatus = serde_json::from_value(serde_json::json!({
            "path": r"C:\usbpool\member",
            "not_content_indexed": true,
            "defender_excluded": false,
            "search_excluded": true
        }))
        .unwrap();
        assert_eq!(legacy_backend.ntfs_compressed, None);

        let legacy_report: ProtectionApplyReport = serde_json::from_value(serde_json::json!({
            "backend_paths": [r"C:\usbpool\member"],
            "defender_verified": true,
            "search_error": null
        }))
        .unwrap();
        assert_eq!(legacy_report.compression_error, None);
    }
}
