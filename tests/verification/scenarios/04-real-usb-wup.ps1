param([switch]$AllowOneTimeWup8NtfsMigration)

$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
if (!([Security.Principal.WindowsPrincipal]::new($identity)).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    throw 'Phase 4 requires elevation'
}
$originalLocal = $env:LOCALAPPDATA
$originalConfig = Join-Path $originalLocal 'winusbpool/gui-config.json'
if (![IO.File]::Exists($originalConfig)) { throw 'The existing UPOOL registration is required for restoration' }
$backup = Join-Path $ctx.Stage 'gui-config.original.json'
[IO.File]::Copy($originalConfig,$backup)
$original = Get-Content -LiteralPath $backup -Encoding UTF8 -Raw | ConvertFrom-Json
$registered = @($original.pools | Where-Object name -eq 'UPOOL')
if ($registered.Count -ne 1) { throw 'Expected exactly one UPOOL registration' }
if (Get-Process winusbpool,usbpool -ErrorAction SilentlyContinue) { throw 'Close existing WinUsbPool GUI and CLI processes before Phase 4' }
$all = @($ctx.Targets | Sort-Object Label)
$four = @($all | Where-Object Label -in @('WUP1','WUP2','WUP6','WUP7'))
$pair = @($all | Where-Object Label -in @('WUP6','WUP7'))
$hubA = ($all | Where-Object Label -eq 'WUP1').HubId
$hubB = ($all | Where-Object Label -eq 'WUP3').HubId
if (!$hubA -or !$hubB -or $hubA -eq $hubB -or
    ($all | Where-Object Label -eq 'WUP2').HubId -ne $hubA -or
    @($all | Where-Object { $_.Label -in @('WUP4','WUP5') -and $_.HubId -ne $hubB }).Count) {
    throw 'External hub A/B layout differs from the planned test topology'
}
$settings = @{ language='en'; hub_write_limits=@{} }
$settings.hub_write_limits[$hubA] = 1
$settings.hub_write_limits[$hubB] = 1
foreach ($key in @('hub_external_power','volume_hub_overrides')) {
    if ($original.$key) { $settings[$key] = $original.$key }
}
$testLocal = Join-Path $ctx.Stage 'localappdata'
$testConfig = Join-Path $testLocal 'winusbpool/gui-config.json'
$snapshot = Get-SystemRecordId
function Get-Disk5PartitionLayout {
    ConvertTo-Json -Compress -Depth 4 -InputObject @(
        Get-Partition -DiskNumber 5 -ErrorAction Stop | Sort-Object PartitionNumber |
            Select-Object PartitionNumber, Guid, Offset, Size, Type, GptType, MbrType, IsActive, IsHidden, NoDefaultDriveLetter
    )
}
$protectedLayout = Get-Disk5PartitionLayout
$protected = @{}
foreach ($label in @('Ventoy','VTOYEFI')) {
    $volume = Get-WupVolume $ctx.Cli $label
    $wantedPart = if ($label -eq 'Ventoy') { 1 } else { 3 }
    if ($volume.DiskNumber -ne 5 -or $volume.PartitionNumber -ne $wantedPart) { throw "Protected volume $label moved" }
    $timer = [Diagnostics.Stopwatch]::StartNew()
    $tree = @(Get-TreeHashes $volume.Root)
    $ctx.Notes.Add("$label initial integrity scan: $($timer.Elapsed.TotalSeconds.ToString('F2'))s")
    Write-VerificationJson $tree (Join-Path $ctx.Stage "$label.before.json")
    $protected[$label] = @{ Volume=$volume; Tree=$tree }
}

function Confirm-UsbPool([object[]]$Volumes) {
    $null = Assert-WupVolumes $ctx.Cli $Volumes $ctx.Labels
}

function Get-UsbMemberRoot($Target) { $Target.Root + '.usbpool' }

function Move-UsbPoolBeforeFormat($Volume) {
    $path = Get-UsbMemberRoot $Volume
    if ([IO.File]::Exists($path)) { throw "Pool path is occupied by a file: $path" }
    if (![IO.Directory]::Exists($path)) { return }
    if ([IO.File]::GetAttributes($path) -band [IO.FileAttributes]::ReparsePoint) { throw "Unsafe pool path: $path" }
    $stageDrive = [IO.Path]::GetPathRoot($ctx.Stage)
    $stageError = 'Format staging must be on a local disk outside the WUP target set'
    if ($stageDrive -notmatch '^[A-Z]:\\$' -or $stageDrive -in $all.Root) {
        throw $stageError
    }
    try {
        $stageVolume = Get-Volume -DriveLetter $stageDrive[0] -ErrorAction Stop
        $targetGuids = @($all.Guid | ForEach-Object { $_.ToLowerInvariant() })
        if ($stageVolume.DriveType -ne 'Fixed' -or !$stageVolume.UniqueId -or
            $stageVolume.UniqueId.ToLowerInvariant() -in $targetGuids) {
            throw $stageError
        }
        $stageParts = @(Get-Partition -DriveLetter $stageDrive[0] -ErrorAction SilentlyContinue)
        if ($stageParts.Count -eq 1) {
            $stagePart = $stageParts[0]
            if ($stagePart.DiskNumber -in $all.DiskNumber -or
                (Get-Disk -Number $stagePart.DiskNumber -ErrorAction Stop).BusType -eq 'USB') {
                throw $stageError
            }
        } elseif ($stageParts.Count -eq 0) {
            $stageMatches = @(Get-WupInventory $ctx.Cli | Where-Object { $_.volume_guid -ieq $stageVolume.UniqueId })
            if ($stageMatches.Count -ne 1) { throw $stageError }
            $stageEntry = $stageMatches[0]
            if ($stageEntry.drive_type -ne 'Fixed' -or
                $stageEntry.bus_type -ieq 'Usb' -or
                $stageEntry.is_system_protected -ne $true -or
                ($null -ne $stageEntry.disk_number -and $stageEntry.disk_number -in $all.DiskNumber)) {
                throw $stageError
            }
        } else {
            throw $stageError
        }
    } catch {
        throw $stageError
    }
    $archive = Join-Path $ctx.Stage "$($Volume.Label)-preformat.usbpool"
    function Copy-PreformatDirectory([string]$Source, [string]$Destination) {
        [IO.Directory]::CreateDirectory($Destination) | Out-Null
        foreach ($file in [IO.Directory]::GetFiles($Source)) {
            if ([IO.File]::GetAttributes($file) -band [IO.FileAttributes]::ReparsePoint) { throw "Reparse point in pool backup: $file" }
            $destinationFile = [IO.Path]::Combine($Destination, [IO.Path]::GetFileName($file))
            [IO.File]::Copy($file, $destinationFile, $true)
        }
        foreach ($directory in [IO.Directory]::GetDirectories($Source)) {
            if ([IO.File]::GetAttributes($directory) -band [IO.FileAttributes]::ReparsePoint) { throw "Reparse point in pool backup: $directory" }
            $destinationDirectory = [IO.Path]::Combine($Destination, [IO.Path]::GetFileName($directory))
            Copy-PreformatDirectory $directory $destinationDirectory
        }
    }
    Copy-PreformatDirectory $path $archive
    Assert-TreeHashes @(Get-TreeHashes $path) $archive "$($Volume.Label)-preformat"
    if (![IO.Directory]::Exists($archive)) { throw "Preformat pool backup is missing: $archive" }
    $ctx.Notes.Add("Preserved $($Volume.Label) pool directory at $archive")
}

function Move-UsbPoolAside([object[]]$Volumes, [string]$Tag) {
    foreach ($volume in $Volumes) {
        Confirm-UsbPool @($volume)
        $path = Get-UsbMemberRoot $volume
        if ([IO.Directory]::Exists($path)) {
            if ([IO.File]::GetAttributes($path) -band [IO.FileAttributes]::ReparsePoint) { throw "Unsafe pool path: $path" }
            $archive = $path + '.verification-' + $Tag + '-' + [Guid]::NewGuid().ToString('N')
            $state.Mutated = $true
            [IO.Directory]::Move($path,$archive)
            $ctx.Notes.Add("Preserved $($volume.Label) pool directory at $archive")
        }
        if ([IO.File]::Exists($path)) { throw "Pool path is occupied by a file: $path" }
        if ([IO.File]::Exists($volume.Root + 'pool.json') -or [IO.File]::Exists($volume.Root + 'superblock.bin')) { throw "Unexpected root-level pool marker on $($volume.Label)" }
    }
}

function New-UsbFixture([string]$Tag,[object[]]$Volumes,[string]$Mode='raid5',[string]$Cache='write-back',[string]$Name=$Tag,[uint64]$MemberQuotaMb) {
    Move-UsbPoolAside $Volumes $Tag
    Confirm-UsbPool $Volumes
    $state.Mutated = $true
    New-PoolFixture -Tag $Tag -Count $Volumes.Count -Mode $Mode -Cache $Cache -Roots @($Volumes | ForEach-Object { Get-UsbMemberRoot $_ }) -Name $Name -MemberQuotaMb $MemberQuotaMb
}

function Test-UsbGuiData($Pool,[object[]]$Volumes,[string]$Source,[int]$Deletes=0,[switch]$Bench,[int]$TimeoutSec=60) {
    $data = $Pool.Drive + '\data'
    $expected = @(Get-TreeHashes $Source)
    Write-VerificationJson $expected (Join-Path $ctx.Stage "$($Pool.Tag).reference.json")
    $watch = $null
    $failure = $null
    try {
        Confirm-UsbPool $Volumes
        Write-GuiRegistration $testConfig $Pool $settings
        $watch = [WupVerification]::new()
        $state.Gui = Start-TrayGui "$($Pool.Tag)-first"
        Wait-Verification { [IO.Directory]::Exists($Pool.Drive + '\') } "$($Pool.Tag) GUI mount" 45
        Copy-VerificationData $Source $data
        if ($Deletes) {
            $deletePath = Join-Path $data 'delete-batch'
            [IO.Directory]::CreateDirectory($deletePath) | Out-Null
            for ($i=0; $i -lt $Deletes; $i++) { [IO.File]::WriteAllText((Join-Path $deletePath "$i.tmp"),'delete') }
            Remove-Item -LiteralPath $deletePath -Recurse
        }
        Assert-TreeHashes $expected $data "$($Pool.Tag)-live"
        if ($Bench -and !$ctx.SkipBuild) {
            $benchDir = $Pool.Drive + '\bench'
            [IO.Directory]::CreateDirectory($benchDir) | Out-Null
            Invoke-SpeedSmoke $benchDir
        }
        Send-TrayControl "$($Pool.Tag)-dump" '--dump-io-flight'
        $logDir = Split-Path $testConfig
        Wait-Verification {
            $logs = @(Get-ChildItem -LiteralPath $logDir -Filter 'io-flight-*.log')
            $logs.Count -gt 0 -and [bool](Select-String -LiteralPath $logs.FullName -Pattern ([regex]::Escape($Pool.Name)) -Quiet)
        } "$($Pool.Tag) I/O flight dump"
        Stop-TrayGui $state.Gui "$($Pool.Tag)-first" -TimeoutSec $TimeoutSec
        $state.Gui = $null
        $finishedWatch = $watch
        $watch = $null
        Assert-WindowWatch $finishedWatch
        Confirm-UsbPool $Volumes
        $watch = [WupVerification]::new()
        $state.Gui = Start-TrayGui "$($Pool.Tag)-again"
        Wait-Verification { [IO.Directory]::Exists($Pool.Drive + '\') } "$($Pool.Tag) GUI remount" 45
        Assert-TreeHashes $expected $data "$($Pool.Tag)-remounted"
        Stop-TrayGui $state.Gui "$($Pool.Tag)-again" -TimeoutSec $TimeoutSec
        $state.Gui = $null
    } catch { $failure = $_ }
    finally {
        try { if ($state.Gui) { Stop-OwnedProcess $state.Gui; $state.Gui = $null } }
        catch { $ctx.Critical.Add($_.Exception.Message) }
        try { if ($watch) { Assert-WindowWatch $watch } }
        catch {
            $ctx.Critical.Add($_.Exception.Message)
            if (!$failure) { $failure = $_ }
        }
    }
    if ($failure) { throw $failure }
}

function Test-UsbRecovery($Pool,[object[]]$Volumes,[string]$Source,[string]$Exclude,[switch]$Rebuild,[string]$Tag="$($Pool.Tag)-recovery") {
    if ($Rebuild) {
        $newMeta = Join-Path $ctx.Stage "$Tag-meta"
        Confirm-UsbPool $Volumes
        Invoke-Cli @('rebuild','--meta',$newMeta,'--disks',($Pool.Roots -join ','),'--json') |
            Set-Content -LiteralPath (Join-Path $ctx.Stage "$Tag-rebuild.json") -Encoding UTF8
        $Pool.Meta = $newMeta
    }
    $use = @($Volumes | Where-Object Label -ne $Exclude)
    Confirm-UsbPool $use
    $restoreRoots = $Pool.Roots
    $Pool.Roots = @($use | ForEach-Object { Get-UsbMemberRoot $_ })
    $daemon = $null
    try {
        $daemon = Start-TestDaemon $Tag
        Mount-TestDaemon $daemon $Pool -Degraded:([bool]$Exclude) -ReadOnly:([bool]$Exclude)
        Assert-TreeHashes @(Get-TreeHashes $Source) ($Pool.Drive + '\data') $Tag
        Dismount-TestDaemon $daemon $Pool
        Stop-TestDaemon $daemon
    } finally {
        try { if ($daemon) { Stop-OwnedProcess $daemon.Process } }
        catch { $ctx.Critical.Add($_.Exception.Message) }
        $Pool.Roots = $restoreRoots
    }
}

function Assert-ProtectedVolumes {
    if ((Get-Disk5PartitionLayout) -cne $protectedLayout) { throw 'Disk 5 partition layout changed' }
    foreach ($label in $protected.Keys) {
        $before = $protected[$label]
        $after = Get-WupVolume $ctx.Cli $label
        if ($after.Guid -ne $before.Volume.Guid -or $after.DiskNumber -ne 5 -or
            $after.PartitionNumber -ne $before.Volume.PartitionNumber -or
            $after.SerialNumber -ne $before.Volume.SerialNumber -or $after.DiskUniqueId -ne $before.Volume.DiskUniqueId -or
            $after.AllocationUnitSize -ne $before.Volume.AllocationUnitSize -or $after.FileSystem -ne $before.Volume.FileSystem -or
            $after.HealthStatus -ne $before.Volume.HealthStatus -or $after.OperationalStatus -ne $before.Volume.OperationalStatus) {
            throw "Protected partition state changed: $label"
        }
        $timer = [Diagnostics.Stopwatch]::StartNew()
        Assert-TreeHashes $before.Tree $after.Root "$label.after"
        $ctx.Notes.Add("$label final integrity scan: $($timer.Elapsed.TotalSeconds.ToString('F2'))s")
    }
}

function Assert-FormatData($Volume) {
    foreach ($marker in @('superblock.bin','pool.json')) {
        if ([IO.File]::Exists($Volume.Root + $marker)) { throw "Root-level pool marker on $($Volume.Label) cannot be backed up by this format path" }
    }
    $report = (Invoke-Cli @('volume','inspect-data',$Volume.Guid)) -join [Environment]::NewLine | ConvertFrom-Json
    if ($report.has_user_data -ne $false) { throw "User data or unknown data state on $($Volume.Label); format denied" }
}

function Assert-Wup8MigrationTarget($Target) {
    if (!$AllowOneTimeWup8NtfsMigration -or $Target.Label -cne 'WUP8' -or $Target.DiskNumber -ne 5 -or
        $Target.PartitionNumber -ne 2 -or $Target.disk_partition_count -ne 3) {
        throw 'WUP8 migration requires explicit authorization and Disk 5 Partition 2'
    }
    $fresh = @(Assert-WupVolumes $ctx.Cli @($Target) $ctx.Labels Pool)[0]
    if ($fresh.FileSystem -eq 'NTFS' -and $fresh.AllocationUnitSize -eq 16384) { throw 'WUP8 already has the requested geometry' }
    $match = @(Get-Volume -ErrorAction Stop | Where-Object UniqueId -eq $fresh.Guid)
    if ($match.Count -ne 1 -or $match[0].Path -ne $fresh.Guid -or $match[0].FileSystemLabel -cne 'WUP8' -or
        $match[0].HealthStatus -ne 'Healthy' -or ($match[0].OperationalStatus -join ',') -ne 'OK') {
        throw 'WUP8 storage object does not agree with the guarded volume'
    }
    $match[0]
}

function Invoke-Wup8Migration($Target) {
    Assert-ProtectedVolumes
    $storageVolume = Assert-Wup8MigrationTarget $Target
    $state.Mutated = $true
    try {
        $formatted = @($storageVolume | Format-Volume -FileSystem NTFS -AllocationUnitSize 16384 -NewFileSystemLabel 'WUP8' -Confirm:$false -Force -ErrorAction Stop)
        if ($formatted.Count -ne 1 -or $formatted[0].Path -ne $Target.Guid) { throw 'Unexpected WUP8 format result' }
        $fresh = @(Assert-WupVolumes $ctx.Cli @($Target) $ctx.Labels Pool)[0]
        if ($fresh.FileSystem -ne 'NTFS' -or $fresh.AllocationUnitSize -ne 16384) { throw 'WUP8 format geometry mismatch' }
        $attrs = [IO.File]::GetAttributes($fresh.Root)
        if ($attrs -band [IO.FileAttributes]::Compressed) {
            Invoke-VerificationCommand compact.exe @('/U','/I',$fresh.Root) | Out-Null
        }
        $attrs = [IO.File]::GetAttributes($fresh.Root)
        if ($attrs -band [IO.FileAttributes]::Compressed) { throw 'WUP8 NTFS compression remains enabled' }
        [IO.File]::SetAttributes($fresh.Root, ($attrs -bor [IO.FileAttributes]::NotContentIndexed))
        if (!([IO.File]::GetAttributes($fresh.Root) -band [IO.FileAttributes]::NotContentIndexed)) { throw 'WUP8 indexing exclusion failed' }
    } finally { Assert-ProtectedVolumes }
}

function Write-QuotaPayload([string]$Path, [long]$Bytes, [byte[]]$Buffer) {
    $file = [IO.File]::Create($Path)
    try {
        for ([long]$offset=0; $offset -lt $Bytes; $offset += $count) {
            $count = [int][Math]::Min([long]$Buffer.Length, [long]($Bytes - $offset))
            [BitConverter]::GetBytes($offset).CopyTo($Buffer, 0)
            $file.Write($Buffer, 0, $count)
        }
        $file.Flush($true)
    } finally { $file.Dispose() }
}

function Test-UsbSaturation($Pool) {
    Confirm-UsbPool $all
    $daemon = Start-TestDaemon 'quota'
    $drive = $Pool.Drive + '\'
    $retained = @{}
    $buffer = [byte[]]::new(4MB)
    [Random]::new(6107).NextBytes($buffer)
    Mount-TestDaemon $daemon $Pool
    $total, $free = [WupVerification]::VolumeSpace($drive)
    if ($total -lt 5GB -or $total -gt 8GB) { throw "Unexpected effective quota capacity: $total" }
    if ((Get-PoolDbScalar $Pool 'SELECT k FROM slabs ORDER BY slab_id LIMIT 1') -ne 7) { throw 'Expected initial RAID5 K=7' }
    foreach ($percent in @(30,60,90)) {
        $long = $drive + "retained-$percent.bin"
        Write-QuotaPayload $long ([long][Math]::Floor([double]$total * 0.05 / 16384.0) * 16384L) $buffer
        $retained[$long] = (Get-FileHash -LiteralPath $long -Algorithm SHA256).Hash
        $currentTotal, $before = [WupVerification]::VolumeSpace($drive)
        $target = [long][Math]::Ceiling([double]$total * [double]$percent / 100.0 / 16384.0) * 16384L
        $installBytes = $target - ([long]$currentTotal - [long]$before)
        if ($installBytes -le 0 -or $installBytes -gt $before) { throw "Invalid quota target for $percent percent" }
        $short = $drive + "install-$percent.bin"
        Write-QuotaPayload $short $installBytes $buffer
        $patchOffset = [long][Math]::Floor([double]$installBytes / 32768.0) * 16384L
        $patch = [IO.File]::Open($short,[IO.FileMode]::Open,[IO.FileAccess]::ReadWrite)
        try {
            $patch.Position = $patchOffset
            $patch.Write($buffer, 0, 16384)
            $patch.Flush($true)
            $patch.Position = $patchOffset
            $actual = [byte[]]::new(16384)
            if ($patch.Read($actual,0,$actual.Length) -ne $actual.Length -or
                [Convert]::ToBase64String($actual) -cne [Convert]::ToBase64String($buffer,0,$actual.Length)) {
                throw "Quota patch content mismatch for $percent percent"
            }
        } finally { $patch.Dispose() }
        $peakTotal, $peak = [WupVerification]::VolumeSpace($drive)
        if ([long]$peakTotal - [long]$peak -lt $target) { throw "Quota fill did not reach $percent percent" }
        [IO.File]::Delete($short)
        Dismount-TestDaemon $daemon $Pool
        Confirm-UsbPool $all
        Invoke-Cli (@('compact','--threshold-pct','30') + (Get-PoolArguments $Pool)) | Out-Null
        Mount-TestDaemon $daemon $Pool
        $afterTotal, $after = [WupVerification]::VolumeSpace($drive)
        $charged = ([long]$peakTotal - [long]$peak) - ([long]$currentTotal - [long]$before)
        $reclaimed = ([long]$peakTotal - [long]$peak) - ([long]$afterTotal - [long]$after)
        if ($charged -le 0 -or $reclaimed * 100 -lt $charged * 95) { throw "Quota reclaim below 95% at $percent percent" }
        $ctx.Notes.Add("Quota $percent percent: $target target bytes, $reclaimed/$charged bytes reclaimed")
        foreach ($file in $retained.Keys) {
            if ((Get-FileHash -LiteralPath $file -Algorithm SHA256).Hash -ne $retained[$file]) { throw "Retained SHA-256 mismatch: $file" }
        }
    }
    Dismount-TestDaemon $daemon $Pool
    Stop-TestDaemon $daemon
}

function Stop-UsbDaemonAbruptly($Daemon, $Pool) {
    Stop-OwnedProcess $Daemon.Process
    Wait-Verification { ![IO.Directory]::Exists($Pool.Drive + '\') } 'mount cleanup after forced daemon termination'
}

function Stop-UsbDaemonDuringRedo($Daemon, $Pool, [IO.FileStream]$Handle, [string]$Redo) {
    $flush = [WupVerification]::FlushForCrash($Handle)
    try {
        $timer = [Diagnostics.Stopwatch]::StartNew()
        while (([IO.FileInfo]::new($Redo)).Length -le 0) {
            if ($flush.IsCompleted) {
                $flush.GetAwaiter().GetResult()
                throw 'Flush finished before a redo record could be observed'
            }
            if ($timer.Elapsed.TotalSeconds -ge 30) { throw 'Timed out observing redo journal publication' }
            Start-Sleep -Milliseconds 2
        }
        Stop-UsbDaemonAbruptly $Daemon $Pool
        if (([IO.FileInfo]::new($Redo)).Length -le 0) { throw 'No redo journal survived forced termination' }
    } finally {
        try {
            if (!$flush.Wait(10000)) {
                Stop-OwnedProcess $Daemon.Process
                throw 'Flush task remained after daemon termination'
            }
        } catch [AggregateException] { if (!$Daemon.Process.HasExited) { throw } }
    }
}

function Test-UsbReplayAndFencing($Pool,[string]$Source) {
    $root = $Pool.Drive + '\'
    $path = $root + 'portable.bin'
    $payload = Join-Path $Source 'big.bin'
    $buffer = [byte[]]::new(8MB)
    [Random]::new(6108).NextBytes($buffer)
    $expectedReplay = Join-Path $ctx.Stage 'quota-replay-reference.bin'
    [IO.File]::Copy($payload, $expectedReplay)
    $reference = [IO.File]::OpenWrite($expectedReplay)
    try { $reference.Write($buffer,0,$buffer.Length) } finally { $reference.Dispose() }
    $replayHash = (Get-FileHash -LiteralPath $expectedReplay -Algorithm SHA256).Hash
    $metaA = $Pool.Meta
    $stageDb = Join-Path $metaA 'stage_v6.db'
    $redo = Join-Path $metaA 'redo_v6.log'
    $stageCount = 'SELECT (SELECT COUNT(*) FROM staged_clusters) + (SELECT COUNT(*) FROM staged_nodes) + (SELECT COUNT(*) FROM staged_truncates)'
    $daemon = Start-TestDaemon 'quota-replay'
    Confirm-UsbPool $all
    Mount-TestDaemon $daemon $Pool
    [IO.File]::Copy($payload, $path, $true)
    Dismount-TestDaemon $daemon $Pool
    Mount-TestDaemon $daemon $Pool
    $handle = [IO.FileStream]::new($path, [IO.FileMode]::Open, [IO.FileAccess]::Write, [IO.FileShare]::ReadWrite, 1)
    try {
        $handle.Write($buffer,0,$buffer.Length)
        if ([WupVerification]::DbScalar($stageDb,$stageCount) -le 0) { throw 'Replay setup did not leave durable staging' }
        Stop-UsbDaemonDuringRedo $daemon $Pool $handle $redo
    } finally { $handle.Dispose() }
    $daemon = Start-TestDaemon 'quota-fencing'
    Mount-TestDaemon $daemon $Pool
    if ((Get-FileHash -LiteralPath $path).Hash -ne $replayHash) { throw 'Forced termination replay SHA-256 mismatch' }
    Dismount-TestDaemon $daemon $Pool
    Invoke-Cli (@('snapshot-meta') + (Get-PoolArguments $Pool)) | Out-Null

    Mount-TestDaemon $daemon $Pool
    $handle = [IO.FileStream]::new($path, [IO.FileMode]::Open, [IO.FileAccess]::Write, [IO.FileShare]::ReadWrite, 1)
    try {
        $handle.Write($buffer,1,$buffer.Length - 1)
        if ([WupVerification]::DbScalar($stageDb,$stageCount) -le 0) { throw 'PC A did not leave stale staging' }
        Stop-UsbDaemonDuringRedo $daemon $Pool $handle $redo
    } finally { $handle.Dispose() }
    $daemon = Start-TestDaemon 'quota-pc-b'
    try {
        $Pool.Meta = Join-Path $ctx.Stage 'quota-pc-b-meta'
        Mount-TestDaemon $daemon $Pool
        [IO.File]::Copy($payload,$path,$true)
        [IO.File]::WriteAllText(($root + 'created-on-b.txt'),'PC B')
        Dismount-TestDaemon $daemon $Pool
    } finally { $Pool.Meta = $metaA }
    Mount-TestDaemon $daemon $Pool
    if ([WupVerification]::DbScalar($stageDb,$stageCount) -ne 0 -or (Get-Item -LiteralPath $redo).Length -ne 0) {
        throw 'PC A retained stale staging or redo after reconnect'
    }
    if ((Get-FileHash -LiteralPath $path).Hash -ne (Get-FileHash -LiteralPath $payload).Hash -or
        [IO.File]::ReadAllText($root + 'created-on-b.txt') -cne 'PC B') { throw 'PC B data did not survive PC A reconnect' }
    Dismount-TestDaemon $daemon $Pool
    Stop-TestDaemon $daemon
}

$state = @{Gui=$null; ResultGui=$null; LastPool=$null; LastVolumes=$null; LastSource=$null; Mutated=$false}
$env:LOCALAPPDATA = $testLocal
$watch = $null
$phaseFailure = $null
$trayStarted = $false
$trayFailed = $false
try {
    Write-Host '4A: guarded NTFS 16 KiB formats'
    $wup8 = $all[-1]
    $migrateWup8 = $wup8.FileSystem -ne 'NTFS' -or $wup8.AllocationUnitSize -ne 16384
    if ($migrateWup8 -and !$AllowOneTimeWup8NtfsMigration) { throw 'WUP8 requires explicit NTFS migration authorization' }
    $format = @($all | Where-Object { $_.FileSystem -ne 'NTFS' -or $_.AllocationUnitSize -ne 16384 })
    foreach ($volume in $format) {
        if ($volume.Label -eq 'WUP8') { $null = Assert-Wup8MigrationTarget $volume }
        else { $null = Assert-WupVolumes $ctx.Cli @($volume) $ctx.Labels VolumeFormat }
        Assert-FormatData $volume
    }
    foreach ($volume in $format) {
        Move-UsbPoolBeforeFormat $volume
        if ($volume.Label -ne 'WUP8') {
            $null = Assert-WupVolumes $ctx.Cli @($volume) $ctx.Labels VolumeFormat
            $poolPath = Get-UsbMemberRoot $volume
            if ([IO.Directory]::Exists($poolPath)) {
                if ([IO.File]::GetAttributes($poolPath) -band [IO.FileAttributes]::ReparsePoint) { throw "Unsafe pool path: $poolPath" }
                $state.Mutated = $true
                [IO.Directory]::Delete($poolPath,$true)
            }
        }
        Assert-FormatData $volume
        if ($volume.Label -eq 'WUP8') {
            Invoke-Wup8Migration $volume
        } else {
            $null = Assert-WupVolumes $ctx.Cli @($volume) $ctx.Labels VolumeFormat
            $state.Mutated = $true
            Invoke-Cli @('volume','format',$volume.Guid,'--label',$volume.Label,'--cluster','16384','--no-backup','--yes') | Out-Null
        }
        $fresh = @(Assert-WupVolumes $ctx.Cli @($volume) $ctx.Labels)[0]
        if ($fresh.FileSystem -ne 'NTFS' -or $fresh.AllocationUnitSize -ne 16384) { throw "$($volume.Label) format geometry mismatch" }
        Invoke-Cli @('volume','inspect-data',$volume.Guid) | Set-Content -Encoding UTF8 -LiteralPath (Join-Path $ctx.Stage "$($volume.Label)-inspect.json")
    }
    Invoke-Cli @('protect','status','--meta',$ctx.Stage,'--mount-root',$original.mount_root) | Out-Null

    Write-Host '4B: four-member RAID5 and offline repair'
    $source = Join-Path $ctx.Stage 'four-reference'
    New-VerificationData $source 300 64
    $pool = New-UsbFixture 'four' $four
    $state.LastPool=$pool; $state.LastVolumes=$four; $state.LastSource=$source
    Test-UsbGuiData $pool $four $source
    Confirm-UsbPool @($four[0])
    Damage-PoolSlab (Get-UsbMemberRoot $four[0])
    Confirm-UsbPool $four
    Test-PoolScrubRepair $pool
    Invoke-Cli (@('snapshot-meta') + (Get-PoolArguments $pool)) | Out-Null
    Move-LostPoolMetadata $pool
    Test-UsbRecovery $pool $four $source -Rebuild -Tag 'four-recovery-rebuilt'
    $daemon = Start-TestDaemon 'four-degraded'
    Confirm-UsbPool $four
    Test-DegradedPoolWrite $daemon $pool 2 $source
    Stop-TestDaemon $daemon
    $retire = $four[2]
    $retireRoot = Get-UsbMemberRoot $retire
    $member = (Get-WupVolume $ctx.Cli 'WUP6').Membership
    if (!$member -or $member.pool_id -ne $pool.Id) { throw 'WUP6 pool membership could not be verified' }
    Move-UsbPoolAside @($retire) 'replacement'
    Confirm-UsbPool $four
    $remainingRoot = $pool.Roots[3]
    $pool.Roots = @($pool.Roots[0],$pool.Roots[1],$pool.Roots[3])
    $replaceOutput = Invoke-Cli (@('replace-member','--member-id',[string]$member.member_id,'--new-disk',$retireRoot) + (Get-PoolArguments $pool))
    if (($replaceOutput -join ' ') -notmatch 'rebuilt [1-9]\d* rows') { throw 'replace-member did not rebuild any rows' }
    $pool.Roots = @($pool.Roots[0],$pool.Roots[1],$retireRoot,$remainingRoot)
    Test-UsbRecovery $pool $four $source -Tag 'four-recovery-replaced'

    Write-Host '4C: eight-member RAID5 quota, replay, degraded write and portability'
    $source = Join-Path $ctx.Stage 'eight-reference'
    New-VerificationData $source 500 128
    $pool = New-UsbFixture 'eight-wb' $all -MemberQuotaMb 1024
    $state.LastPool=$pool; $state.LastVolumes=$all; $state.LastSource=$source
    Test-UsbGuiData $pool $all $source -Deletes 200 -Bench -TimeoutSec 150
    Test-UsbSaturation $pool
    Test-UsbReplayAndFencing $pool $source
    $daemon = Start-TestDaemon 'eight-degraded'
    Confirm-UsbPool $all
    Test-DegradedPoolWrite $daemon $pool 7 $source -AfterResync { param($beforeSlab)
        if ((Get-PoolDbScalar $pool "SELECT COUNT(*) FROM slabs WHERE slab_id > $beforeSlab AND k = 6") -eq 0) {
            throw 'No new RAID5 slab with K=6 was allocated during degraded writes'
        }
    }
    Stop-TestDaemon $daemon
    $source = Join-Path $ctx.Stage 'smoke-reference'
    New-VerificationData $source 16 32
    $pool = New-UsbFixture 'eight-wt' $all -Cache write-through
    $state.LastPool=$pool; $state.LastVolumes=$all; $state.LastSource=$source
    Test-UsbGuiData $pool $all $source -TimeoutSec 150
    $pool = New-UsbFixture 'pair' $pair -Mode raid0 -Cache write-through
    $state.LastPool=$pool; $state.LastVolumes=$pair; $state.LastSource=$source
    Test-UsbGuiData $pool $pair $source -TimeoutSec 150
} catch { $phaseFailure = $_ }
finally {
    try {
        if ($state.Gui) { Stop-OwnedProcess $state.Gui; $state.Gui = $null }
        foreach ($process in $ctx.Processes) { Stop-OwnedProcess $process }
        if ($state.LastPool) {
            Wait-Verification { ![IO.Directory]::Exists($state.LastPool.Drive + '\') } 'test mount cleanup before UPOOL restoration'
        }
        Write-Host '4D: hardware and protected partition comparison, UPOOL restoration'
        $events = @(Get-StorageEvents $snapshot)
        $afterInventory = @(Get-WupInventory $ctx.Cli)
        $unhealthy = foreach ($volume in $all) {
            try {
                $current = Get-WupVolume $ctx.Cli $volume.Label $afterInventory
                if ($current.HealthStatus -ne 'Healthy' -or $current.OperationalStatus -ne 'OK') { $volume.Label }
            } catch { $volume.Label }
        }
        $unhealthy = @($unhealthy)
        $affected = @($unhealthy + @($all | Where-Object {
            $diskPattern = 'Harddisk' + $_.DiskNumber + '(?:\\|\b)'
            @($events | Where-Object Message -match $diskPattern).Count
        } | Select-Object -ExpandProperty Label) | Select-Object -Unique)
        Write-VerificationJson @(Get-Volume | Select-Object FileSystemLabel,Path,HealthStatus,OperationalStatus) (Join-Path $ctx.Stage 'volume-health.json')
        if ($unhealthy.Count) { $ctx.HealthErrors.Add("Unhealthy or missing: $($unhealthy -join ', ')") }
        Assert-ProtectedVolumes
        if ($state.LastPool -and $state.LastPool.Mode -eq 'raid5' -and $affected.Count -eq 1 -and $affected[0] -in $state.LastVolumes.Label) {
            try {
                Test-UsbRecovery $state.LastPool $state.LastVolumes $state.LastSource -Exclude $affected[0] -Tag 'bucket-a-recovery'
                $ctx.Notes.Add('Bucket A: surviving members matched the reference SHA-256 tree')
            } catch { $ctx.Critical.Add("Bucket A recovery check: $($_.Exception.Message)") }
        } elseif ($phaseFailure -and !$events.Count -and !$unhealthy.Count -and $state.LastPool -and
            $phaseFailure.Exception -is [TimeoutException] -and $phaseFailure.Exception.Message -match 'shutdown|unmount|safe\.exit') {
            try {
                Test-UsbRecovery $state.LastPool $state.LastVolumes $state.LastSource -Rebuild -Tag 'bucket-b-recovery'
                $ctx.Notes.Add('Bucket B: rebuilt metadata and verified files against the reference SHA-256 tree')
            } catch { $ctx.Critical.Add("Bucket B recovery check: $($_.Exception.Message)") }
        }
        if ($state.Mutated) {
            if ($unhealthy.Count) { throw 'Clean UPOOL restoration requires all eight healthy target volumes' }
            $registration = @{}
            foreach ($key in @('pool_id','name','meta_dir','mount_point','mount_mode','auto_mount','raid_mode','cache_mode','ram_cache_mb','cache_mb')) {
                if ($registered[0].PSObject.Properties[$key]) { $registration[$key] = $registered[0].$key }
            }
            $registration['compression'] = 'none'
            if (!$registration.raid_mode) { $registration['raid_mode'] = 'raid5' }
            $originalMeta = [string]$registration.meta_dir
            if ($originalMeta.StartsWith('\\?\UNC\',[StringComparison]::OrdinalIgnoreCase)) {
                $originalMeta = '\\' + $originalMeta.Substring(8)
            } elseif ($originalMeta.StartsWith('\\?\')) { $originalMeta = $originalMeta.Substring(4) }
            $cleanMeta = [IO.Path]::Combine([IO.Path]::GetDirectoryName($originalMeta),('UPOOL-verified-' + [Guid]::NewGuid().ToString('N')))
            $mountPoint = $registration.mount_point
            if ($mountPoint -notmatch '^[D-Z]:$' -or [IO.Directory]::Exists($mountPoint + '\')) { throw 'Original UPOOL drive is unavailable' }
            Confirm-UsbPool $all
            Move-UsbPoolAside $all 'restored'
            Confirm-UsbPool $all
            $roots = @($all | ForEach-Object { Get-UsbMemberRoot $_ })
            $init = @('init','--name',$registration.name,'--meta',$cleanMeta,'--disks',($roots -join ','),'--format-version','6','--compression','none')
            $options = [ordered]@{
                raid_mode='--mode'; cache_mode='--cache-mode'
                ram_cache_mb='--ram-cache-mb'; cache_mb='--cache-mb'
            }
            foreach ($key in $options.Keys) {
                if ($null -ne $registration[$key]) { $init += @($options[$key],[string]$registration[$key]) }
            }
            $created = (Invoke-Cli $init) -join [Environment]::NewLine
            if ($created -notmatch '(?m)^Pool ID: ([a-f0-9-]+)') { throw 'Missing restored UPOOL ID in init output' }
            $registration['pool_id'] = $Matches[1]
            $registration['meta_dir'] = $cleanMeta
            $existing = @($original.pools | Where-Object name -ne 'UPOOL')
            $restored = @{}
            foreach ($prop in $original.PSObject.Properties) { $restored[$prop.Name] = $prop.Value }
            $restored['pools'] = $existing + @($registration)
            $registry = @{}
            if ($original.volume_registry) {
                foreach ($prop in $original.volume_registry.PSObject.Properties) { $registry[$prop.Name.ToLowerInvariant()] = $prop.Value }
            }
            foreach ($volume in $all) {
                $member = (Get-WupVolume $ctx.Cli $volume.Label).Membership
                if (!$member -or $member.pool_id -ne $registration.pool_id) { throw "Restored membership missing on $($volume.Label)" }
                $key = $volume.Guid.ToLowerInvariant()
                $record = @{original_drive_letter=$null; managed_mount_path=$null}
                foreach ($prop in $registry[$key].PSObject.Properties) { $record[$prop.Name] = $prop.Value }
                $record['last_label'] = $volume.Label
                $record['last_pool_id'] = $registration.pool_id
                $record['last_member_id'] = $member.member_id
                $registry[$key] = $record
            }
            $restored['volume_registry'] = $registry
            $tempConfig = $originalConfig + '.verification-' + [Guid]::NewGuid().ToString('N')
            try {
                Write-VerificationJson $restored $tempConfig
                [IO.File]::Replace($tempConfig,$originalConfig,($tempConfig + '.previous'))
            } finally {
                try {
                    [IO.File]::Delete($tempConfig)
                    [IO.File]::Delete($tempConfig + '.previous')
                } catch { $ctx.Critical.Add($_.Exception.Message) }
            }
            Assert-ProtectedVolumes
            $env:LOCALAPPDATA = $originalLocal
            if (Get-Process winusbpool -ErrorAction SilentlyContinue) { throw 'GUI single-instance endpoint is already occupied' }
            $watch = [WupVerification]::new()
            (New-Object -ComObject Shell.Application).ShellExecute($ctx.Gui, '--tray', $ctx.Repo, 'open', 0)
            Wait-Verification {
                if (!$state.ResultGui) {
                    $state.ResultGui = Get-Process winusbpool -ErrorAction SilentlyContinue | Select-Object -First 1
                    if (!$state.ResultGui) { return $false }
                    $watch.Track($state.ResultGui.Id)
                }
                $state.ResultGui.Refresh()
                if ($state.ResultGui.HasExited) { throw 'Independent GUI exited during startup' }
                if ($registration.auto_mount) { return [IO.Directory]::Exists($mountPoint + '\') }
                ((Get-Date) - $state.ResultGui.StartTime).TotalSeconds -ge 2
            } 'independent UPOOL tray startup' 45
            $ctx.Notes.Add("Restored UPOOL registration at $mountPoint; independent tray PID $($state.ResultGui.Id)")
            $trayStarted = $true
        }
    } catch {
        $ctx.Critical.Add($_.Exception.Message)
        if (!$phaseFailure) { $phaseFailure = $_ }
    } finally {
        $env:LOCALAPPDATA = $originalLocal
        try { if ($watch) { Assert-WindowWatch $watch } }
        catch {
            $ctx.Critical.Add($_.Exception.Message)
            if (!$phaseFailure) { $phaseFailure = $_ }
            $trayFailed = $true
        }
        if ($state.ResultGui) {
            try { if ($trayFailed -or !$trayStarted) { Stop-OwnedProcess $state.ResultGui } }
            catch { $ctx.Critical.Add($_.Exception.Message) }
            finally { $state.ResultGui.Dispose() }
        }
    }
}
if ($phaseFailure) { throw $phaseFailure }
