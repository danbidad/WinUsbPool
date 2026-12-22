[CmdletBinding()]
param(
    [ValidateSet('quick','standard','full-usb')] [string]$Profile = 'standard',
    [string[]]$Phases,
    [string[]]$AllowWupLabels,
    [switch]$ConfirmDestructive,
    [switch]$AllowOneTimeWup8NtfsMigration,
    [switch]$SkipBuild,
    [switch]$DryRun
)
$ErrorActionPreference = 'Stop'
. "$PSScriptRoot/lib/common.ps1"
. "$PSScriptRoot/lib/usb-guard.ps1"

$names = @('static-and-unit','engine-and-cli','daemon-and-winfsp','gui-tray-background','real-usb-wup')
$plans = @(
    'Workspace checks and tests, UI checks, CLI and GUI release build',
    'Local members, data and recovery matrix, offline maintenance and crash replay',
    'Isolated daemon, Disk/Network WinFsp I/O and benchmark',
    'Isolated LOCALAPPDATA, hidden relaunch/exit, auto-mount and fault diagnostics',
    '4A NTFS 16 KiB on WUP1-7 and optional WUP8 migration, 4B four-member RAID5, 4C eight-member RAID5 and RAID0, 4D integrity and UPOOL restoration'
)
$labels = @($AllowWupLabels -split ',' | ForEach-Object { $_.Trim().ToUpperInvariant() } | Where-Object { $_ } | Select-Object -Unique)
$allLabels = @(1..8 | ForEach-Object { "WUP$_" })
$selected = if ($PSBoundParameters.ContainsKey('Phases')) {
    $Phases -split ',' | ForEach-Object {
        if ($_.Trim() -notmatch '^[0-4]$') { throw "Unknown phase: $_" }
        [int]$_.Trim()
    }
} else {
    switch ($Profile) {
        'quick' { 0; 1 }
        'standard' { 0..3 }
        'full-usb' { 0..4 }
    }
}
$selected = @($selected | Sort-Object -Unique)
if (!$selected.Count) { throw 'Select at least one phase' }
if ($AllowOneTimeWup8NtfsMigration -and 4 -notin $selected) { throw 'WUP8 migration requires Phase 4' }
if (4 -in $selected) {
    if (!$ConfirmDestructive -or @($allLabels | Where-Object { $_ -notin $labels }).Count -or @($labels | Where-Object { $_ -notin $allLabels }).Count) {
        throw 'Phase 4 requires -ConfirmDestructive and an explicit allowlist of WUP1 through WUP8'
    }
}
$repo = Split-Path (Split-Path $PSScriptRoot)
$ctx = @{
    Repo=$repo; Cli=(Join-Path $repo 'target/release/usbpool.exe'); Gui=(Join-Path $repo 'target/release/winusbpool.exe')
    SkipBuild=[bool]$SkipBuild; Labels=$labels; Targets=@(); Results=[Collections.Generic.List[object]]::new()
}
Write-Host "Profile=$Profile Phases=$($selected -join ',') SkipBuild=$([bool]$SkipBuild) DryRun=$([bool]$DryRun)"
foreach ($phase in $selected) { Write-Host "Phase $phase - $($plans[$phase])" }
function Confirm-Phase4Targets {
    $inventory = @(Get-WupInventory $ctx.Cli)
    $ctx.Targets = @($allLabels | ForEach-Object { Get-WupVolume $ctx.Cli $_ $inventory })
    $null = Assert-WupVolumes $ctx.Cli $ctx.Targets $ctx.Labels -DryRun:$DryRun
    $null = Assert-WupVolumes $ctx.Cli @($ctx.Targets | Where-Object Label -ne 'WUP8') $ctx.Labels VolumeFormat -DryRun:$DryRun
    $wup8 = $ctx.Targets | Where-Object Label -eq 'WUP8'
    $decision = Test-WupTarget $wup8 $wup8 -AllowWupLabels $labels -Operation VolumeFormat -DryRun:$DryRun
    if ($decision.Allowed) { throw 'WUP8 OS format guard failed' }
    Write-Host 'USB guard PASS: WUP1-8 pool; WUP1-7 volume format; WUP8 default format denied'
}
if (4 -notin $selected) { Write-Host 'USB guard: Phase 4 disabled' }
elseif ($DryRun) { Confirm-Phase4Targets }
if ($DryRun) { return }

Initialize-VerificationNative
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$ctx.Out = Join-Path $PSScriptRoot "results/$stamp"
New-Item -ItemType Directory -Path $ctx.Out | Out-Null
$previousState = [WupVerification]::SetThreadExecutionState(2147483649)
if (!$previousState) { throw 'SetThreadExecutionState failed' }
Push-Location $repo
try {
    foreach ($phase in $selected) {
        $ctx.Stage = Join-Path $ctx.Out ('phase-{0:D2}' -f $phase)
        New-Item -ItemType Directory -Path $ctx.Stage | Out-Null
        $ctx.Processes = [Collections.Generic.List[Diagnostics.Process]]::new()
        $ctx.Notes = [Collections.Generic.List[string]]::new()
        $ctx.HealthErrors = [Collections.Generic.List[string]]::new()
        $ctx.Critical = [Collections.Generic.List[string]]::new()
        $watermark = Get-SystemRecordId
        $timer = [Diagnostics.Stopwatch]::StartNew()
        $failure = $null
        try {
            if ($phase -eq 4) { Confirm-Phase4Targets }
            if ($phase -gt 0 -and !(Test-Path -LiteralPath $ctx.Cli -PathType Leaf)) { throw "Missing release CLI: $($ctx.Cli)" }
            $scenario = Join-Path $PSScriptRoot ('scenarios/{0:D2}-{1}.ps1' -f $phase,$names[$phase])
            if ($phase -eq 4) { & $scenario -AllowOneTimeWup8NtfsMigration:$AllowOneTimeWup8NtfsMigration }
            else { & $scenario }
        } catch { $failure = $_ }
        finally {
            foreach ($process in $ctx.Processes) {
                try { Stop-OwnedProcess $process } catch { $ctx.Critical.Add($_.Exception.Message) }
                finally { $process.Dispose() }
            }
            try { $events = @(Get-StorageEvents $watermark) }
            catch { $events = @(); $ctx.Critical.Add($_.Exception.Message) }
            $bucket = @()
            if ($events.Count -or $ctx.HealthErrors.Count) { $bucket += 'A' }
            if ($ctx.Critical.Count) { $bucket += 'C' }
            if ($failure) {
                if ($failure.Exception -is [TimeoutException] -and !$bucket.Count -and $failure.Exception.Message -match 'shutdown|unmount|safe\.exit') {
                    $bucket += 'B'
                } elseif ($failure.Exception.Message -match 'SHA-256|panic|deadlock|Foreground|Visible HWND|member label|remained' -or !$bucket.Count) {
                    if ('C' -notin $bucket) { $bucket += 'C' }
                }
            }
            $row = [pscustomobject]@{
                Phase=$phase; Status=$(if ($failure -or $bucket.Count) { 'FAIL' } else { 'PASS' })
                Seconds=[Math]::Round($timer.Elapsed.TotalSeconds,2); Bucket=($bucket -join ',')
                Error=$(if ($failure) { $failure.Exception.Message }); Artifacts=$ctx.Stage; Events=$events
                Notes=@($ctx.Notes.ToArray()) + @($ctx.HealthErrors.ToArray()) + @($ctx.Critical.ToArray())
            }
            $ctx.Results.Add($row)
            Write-VerificationReport
            Write-Host "Phase $phase $($row.Status) $($row.Seconds)s $($row.Bucket) $($row.Error)"
        }
        if ($row.Status -eq 'FAIL') { throw "Phase $phase failed. Report: $($ctx.Out)\report.md" }
    }
} finally {
    Pop-Location
    [WupVerification]::SetThreadExecutionState($previousState) | Out-Null
}
