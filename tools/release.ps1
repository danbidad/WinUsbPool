<#
.SYNOPSIS
    Builds a signed WinUsbPool MSI installer and generates latest.json for GitHub Releases.

.DESCRIPTION
    1. Builds target\release\usbpool.exe (bundled as externalBin).
    2. Runs `tauri build` with TAURI_SIGNING_PRIVATE_KEY to produce the MSI and .msi.sig.
    3. Generates latest.json in target\release\bundle\msi\ for tauri-plugin-updater.
    4. Optionally uploads the artifacts to GitHub Releases via `gh` when -Upload is passed.

.EXAMPLE
    .\tools\release.ps1
    .\tools\release.ps1 -Notes "Add RAID 5 and auto-updater" -Upload
#>

[CmdletBinding()]
param(
    [string]$SigningKey = '',
    [string]$Repo = 'danbidad/WinUsbPool',
    [string]$Notes = '',
    [switch]$Upload,
    [switch]$SkipBuild
)

$ErrorActionPreference = 'Stop'

$Root = Split-Path -Parent $PSScriptRoot
$TauriConfigPath = Join-Path $Root 'crates\winusbpool-gui\src-tauri\tauri.conf.json'
$TauriConfig = Get-Content -Raw -Encoding UTF8 $TauriConfigPath | ConvertFrom-Json
$Version = $TauriConfig.version
$Tag = "v$Version"
$ProductName = $TauriConfig.productName

if (-not $Notes) {
    $Notes = "$ProductName $Tag"
}

$WinFspMsi = Join-Path $Root 'installer\resources\winfsp-2.2.26323.msi'
if (-not (Test-Path $WinFspMsi)) {
    throw "Missing WinFsp MSI: $WinFspMsi. Download it from https://github.com/winfsp/winfsp/releases/download/v2.2/winfsp-2.2.26323.msi"
}

$BundleDir = Join-Path $Root 'target\release\bundle\msi'
$MsiName = "${ProductName}_${Version}_x64_en-US.msi"
$MsiPath = Join-Path $BundleDir $MsiName
$SigPath = "$MsiPath.sig"
$LatestJsonPath = Join-Path $BundleDir 'latest.json'

if (-not $SkipBuild) {
    $HadPrivateKey = Test-Path Env:TAURI_SIGNING_PRIVATE_KEY
    $OriginalPrivateKey = $env:TAURI_SIGNING_PRIVATE_KEY

    try {
        if (-not $SigningKey) {
            if ($env:TAURI_SIGNING_PRIVATE_KEY) {
                $SigningKey = $env:TAURI_SIGNING_PRIVATE_KEY
            } else {
                $DefaultKey = Join-Path $env:USERPROFILE '.tauri\winusbpool.key'
                if (Test-Path $DefaultKey) {
                    $SigningKey = $DefaultKey
                }
            }
        }
        if (-not $SigningKey) {
            throw 'Signing key not found. Set TAURI_SIGNING_PRIVATE_KEY or pass -SigningKey.'
        }

        $env:TAURI_SIGNING_PRIVATE_KEY = $SigningKey

        Write-Host "==> Building usbpool-cli (release)" -ForegroundColor Cyan
        Push-Location $Root
        try {
            & cargo build --release -p usbpool-cli
            if ($LASTEXITCODE -ne 0) {
                throw 'cargo build --release -p usbpool-cli failed'
            }
        } finally {
            Pop-Location
        }

        # The externalBin entry resolves to usbpool-<triple>.exe, so a leftover
        # copy from an earlier release would silently bundle the old CLI.
        $CliExe = Join-Path $Root 'target\release\usbpool.exe'
        $CliVersion = (& $CliExe --version) -replace '^\S+\s+', ''
        if ($CliVersion -ne $Version) {
            throw "usbpool.exe reports $CliVersion, expected $Version"
        }
        $Triple = (& rustc -vV | Select-String '^host:').Line -replace '^host:\s*', ''
        Copy-Item $CliExe (Join-Path $Root "target\release\usbpool-$Triple.exe") -Force

        Write-Host "==> Building signed Tauri MSI ($Version)" -ForegroundColor Cyan
        $UiDir = Join-Path $Root 'crates\winusbpool-gui\ui'
        Push-Location $UiDir
        try {
            & npm run tauri build
            if ($LASTEXITCODE -ne 0) {
                throw 'npm run tauri build failed'
            }
        } finally {
            Pop-Location
        }
    } finally {
        if ($HadPrivateKey) {
            $env:TAURI_SIGNING_PRIVATE_KEY = $OriginalPrivateKey
        } else {
            Remove-Item Env:TAURI_SIGNING_PRIVATE_KEY -ErrorAction SilentlyContinue
        }
    }
}

if (-not (Test-Path $MsiPath)) {
    throw "MSI not found: $MsiPath"
}
if (-not (Test-Path $SigPath)) {
    throw "Signature file not found: $SigPath"
}

$Signature = (Get-Content -Raw -Encoding UTF8 $SigPath).Trim()
$Manifest = [ordered]@{
    version   = $Version
    notes     = $Notes
    pub_date  = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
    platforms = [ordered]@{
        'windows-x86_64' = [ordered]@{
            url       = "https://github.com/$Repo/releases/download/$Tag/$MsiName"
            signature = $Signature
        }
    }
}

$Json = $Manifest | ConvertTo-Json -Depth 4
[System.IO.File]::WriteAllText($LatestJsonPath, "$Json`n", [System.Text.UTF8Encoding]::new($false))

Write-Host "==> Release artifacts ready:" -ForegroundColor Green
Write-Host "    MSI:         $MsiPath"
Write-Host "    Signature:   $SigPath"
Write-Host "    latest.json: $LatestJsonPath"

if ($Upload) {
    if (-not (Get-Command gh -ErrorAction SilentlyContinue)) {
        throw 'GitHub CLI (gh) is not installed. Install it (`winget install GitHub.cli`) and run `gh auth login`, or upload the three files manually on GitHub Releases.'
    }
    Write-Host "==> Uploading release $Tag to $Repo" -ForegroundColor Cyan
    & gh release view $Tag --repo $Repo *> $null
    if ($LASTEXITCODE -eq 0) {
        & gh release upload $Tag $MsiPath $SigPath $LatestJsonPath --repo $Repo --clobber
    } else {
        & gh release create $Tag $MsiPath $SigPath $LatestJsonPath --repo $Repo --title "$ProductName $Tag" --notes $Notes
    }
    if ($LASTEXITCODE -ne 0) {
        throw 'Failed to publish GitHub release'
    }
    Write-Host "==> GitHub Release $Tag published." -ForegroundColor Green
}
