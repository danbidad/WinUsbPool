use std::{
    ffi::OsStr,
    fs, io,
    path::{Component, Path, PathBuf, Prefix},
};

use serde::{Deserialize, Serialize};
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NOT_CONTENT_INDEXED, FILE_ATTRIBUTE_REPARSE_POINT,
};

use crate::{
    admin::is_elevated,
    search::CrawlScope,
    volumes::app_root,
    win::{attributes, existing_ancestor, powershell, set_not_indexed},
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
    pub search_error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProtectionApplyReport {
    pub backend_paths: Vec<PathBuf>,
    pub defender_verified: bool,
    pub search_error: Option<String>,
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
        } catch { $report.preference_error = $_.Exception.Message }
        ConvertTo-Json -InputObject $report -Compress
    ", &[("USBPOOL_ELEVATED", OsStr::new(if is_elevated() { "1" } else { "0" }))])
        .and_then(|json| Ok(serde_json::from_str::<DefenderStatus>(&json)?));
    let defender_error = match &defender {
        Ok(report) => report
            .status_error
            .as_ref()
            .or(report.preference_error.as_ref())
            .cloned(),
        Err(error) => Some(error.to_string()),
    };
    let defender = defender.ok();
    let defender_exclusions_readable = defender.as_ref().is_some_and(|report| {
        report.preference_error.is_none()
            && !report.exclusions_hidden
            && (is_elevated() || !report.exclusions.is_empty())
    });
    let scope = CrawlScope::open();
    let mut search_error = scope.as_ref().err().map(ToString::to_string);
    let mut paths = Vec::with_capacity(backend_paths.len());
    for path in backend_paths {
        let path = std::path::absolute(path)?;
        let search_excluded = scope
            .as_ref()
            .ok()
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
                .map(|report| report.exclusions.iter().any(|item| same_path(item, &path))),
            search_excluded,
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
    for path in &paths {
        fs::create_dir_all(path)?;
        validate_backend_path(path)?;
        set_not_indexed(path)?;
    }
    let json = serde_json::to_string(&paths)?;
    powershell(
        r"
        $paths = @(ConvertFrom-Json -InputObject $env:USBPOOL_BACKENDS)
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

    let search_error = CrawlScope::open()
        .and_then(|scope| scope.exclude(&paths))
        .err()
        .map(|error| error.to_string());
    Ok(ProtectionApplyReport {
        backend_paths: paths,
        defender_verified: true,
        search_error,
    })
}

fn same_path(value: &str, path: &Path) -> bool {
    value.trim_end_matches(['\\', '/']).to_lowercase()
        == path
            .to_string_lossy()
            .trim_end_matches(['\\', '/'])
            .to_lowercase()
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
            Some("usbpool" | "mounts" | "pools" | "meta")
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
