$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
$isAdmin = [Security.Principal.WindowsPrincipal]::new($identity).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
$originalLocal = $env:LOCALAPPDATA
$env:LOCALAPPDATA = Join-Path $ctx.Stage 'localappdata'
$app = Join-Path $env:LOCALAPPDATA 'winusbpool'
$configPath = Join-Path $app 'gui-config.json'
$watch = $null
$gui = $null
$vhd = Join-Path $ctx.Stage 'gui-member.vhd'
$attached = $false
$offline = $false
$localMemberCreated = $false
$restoreMemberAcl = $false
$failure = $null
try {
    if ($isAdmin) {
        $script = Join-Path $ctx.Stage 'create-vhd.txt'
        @(('create vdisk file="{0}" maximum=1024 type=expandable' -f $vhd), 'exit') |
            Set-Content -LiteralPath $script -Encoding ASCII
        try { $diskpartOutput = Invoke-VerificationCommand diskpart.exe @('/s',$script) }
        catch {
            $commandLog = Join-Path $ctx.Stage 'commands.log'
            if ([IO.File]::Exists($commandLog)) { Write-Warning (Get-Content -LiteralPath $commandLog -Encoding UTF8 -Raw) }
            throw
        }
        if (![IO.File]::Exists($vhd)) {
            throw "DiskPart exited 0 without creating disposable VHD '$vhd'. Output:`r`n$($diskpartOutput -join [Environment]::NewLine)"
        }
        Mount-DiskImage -ImagePath $vhd -StorageType VHD -NoDriveLetter -ErrorAction Stop | Out-Null
        $attached = $true
        $disk = @(Get-DiskImage -ImagePath $vhd | Get-Disk)
        if ($disk.Count -ne 1 -or $disk[0].BusType -ne 'File Backed Virtual' -or $disk[0].PartitionStyle -ne 'RAW' -or
            $disk[0].IsBoot -or $disk[0].IsSystem -or $disk[0].NumberOfPartitions -ne 0) {
            throw 'Could not verify disposable image disk'
        }
        $initialized = Initialize-Disk -InputObject $disk[0] -PartitionStyle GPT -PassThru
        $diskNumber = $initialized.Number
        $partition = New-Partition -InputObject $initialized -UseMaximumSize -AssignDriveLetter
        $null = Format-Volume -Partition $partition -FileSystem NTFS -AllocationUnitSize 16384 -NewFileSystemLabel 'WUP-VIRTUAL' -Confirm:$false
        $member = "$($partition.DriveLetter):\.usbpool"
        $eventMember = $dumpMember = 'Member 1 \((?:[^\r\n]*? / )?WUP-VIRTUAL(?: / [^\r\n]*)?\)'
    } else {
        $stage = (Get-Item -LiteralPath $ctx.Stage -ErrorAction Stop).FullName
        $member = Join-Path $stage 'WUP-LOCAL-MEMBER'
        New-Item -ItemType Directory -Path $member -ErrorAction Stop | Out-Null
        $localMemberCreated = $true
        $sid = '*' + $identity.User.Value
        $pathPrefix = '\\?\'
        $eventMember = 'Member 1 \((?:' + [regex]::Escape($pathPrefix) + ')?' + [regex]::Escape($member) + '\)'
        # The flight log renders labels with Rust Debug formatting, which doubles path separators.
        $dumpMember = 'Member 1 \((?:' + [regex]::Escape($pathPrefix.Replace('\','\\')) + ')?' + [regex]::Escape($member.Replace('\','\\')) + '\)'
    }
    $dumpPattern = '^member=0 label="' + $dumpMember + '"$'
    $pool = New-PoolFixture -Tag 'gui-auto' -Count 1 -Mode raid0 -Cache write-through -L2 0 -Roots @($member)
    Write-GuiRegistration $configPath $pool @{language='en'}

    $log = Join-Path $app 'gui.log'
    $events = Join-Path $app 'gui-events.log'
    $watch = [WupVerification]::new()
    foreach ($launch in @('--tray','--minimized')) {
        $tag = $launch.TrimStart('-')
        $logStart = if (Test-Path -LiteralPath $log) { @(Get-Content -LiteralPath $log -Encoding UTF8).Count } else { 0 }
        $gui = Start-TrayGui $tag @($launch,'--no-auto-mount')
        Send-TrayControl "$tag-relaunch" '--tray'
        Send-TrayControl "$tag-dump" '--dump-io-flight'
        Wait-Verification {
            if (![IO.File]::Exists($log)) { return $false }
            $lines = (Get-Content -LiteralPath $log -Encoding UTF8 | Select-Object -Skip $logStart) -join ' '
            $lines -match 'relaunch ignored' -and $lines -match 'manual dump skipped: no mounted pools'
        } 'background relaunch and dump dispatch'
        if ([IO.Directory]::Exists($pool.Drive + '\')) { throw '--no-auto-mount mounted the registered fixture' }
        Stop-TrayGui $gui $tag
        $gui = $null
    }

    $gui = Start-TrayGui 'auto' @('--tray')
    $root = $pool.Drive + '\'
    Wait-Verification { [IO.Directory]::Exists($root) } 'GUI fixture auto-mount'
    $reference = Join-Path $ctx.Stage 'reference'
    New-VerificationData $reference 12 2
    Copy-VerificationData $reference ($root + 'data')
    Assert-TreeHashes @(Get-TreeHashes $reference) ($root + 'data') 'auto-mounted'
    Send-TrayControl 'auto-dump' '--dump-io-flight'
    Wait-Verification { @(Get-ChildItem -LiteralPath $app -Filter 'io-flight-*.log').Count -ge 1 } 'manual I/O flight log'
    $flight = @(Get-ChildItem -LiteralPath $app -Filter 'io-flight-*.log')
    if (!(Select-String -LiteralPath $flight.FullName -Pattern $dumpPattern -Quiet)) { throw 'I/O flight member label or ID missing' }

    if (!$isAdmin) {
        # ACL changes apply to new opens. Restart to release the backing files opened by the hash check.
        Stop-TrayGui $gui 'auto'
        $gui = $null
        Wait-Verification { ![IO.Directory]::Exists($root) } 'first GUI mount released'
        $gui = Start-TrayGui 'acl-fault' @('--tray')
        Wait-Verification { [IO.Directory]::Exists($root) } 'GUI fixture auto-mount before ACL fault'
    }
    $eventCount = @(Get-Content -LiteralPath $events -Encoding UTF8).Count
    if ($isAdmin) {
        Set-Disk -Number $diskNumber -IsOffline $true
        $offline = $true
    } else {
        $restoreMemberAcl = $true
        Invoke-VerificationCommand icacls.exe @($member,'/deny',($sid + ':(OI)(CI)(W)')) | Out-Null
    }
    $ioFailure = $false
    try {
        $stream = [IO.File]::Create($root + 'fault.bin')
        try { $buffer=[IO.File]::ReadAllBytes((Join-Path $reference 'big.bin')); $stream.Write($buffer,0,$buffer.Length); $stream.Flush($true) }
        finally { $stream.Dispose() }
    } catch [IO.IOException], [UnauthorizedAccessException] { $ioFailure = $true }
    Wait-Verification {
        $details = Get-Content -LiteralPath $events -Encoding UTF8 | Select-Object -Skip $eventCount
        if (!($details -match ('\[error\] .* \u00b7 ' + $eventMember + ' \u00b7 '))) { return $false }
        $automatic = @(Get-ChildItem -LiteralPath $app -Filter 'io-flight-*.log' | Where-Object FullName -notin $flight.FullName)
        $automatic.Count -gt 0 -and (Select-String -LiteralPath $automatic.FullName -Pattern $dumpPattern -Quiet)
    } 'fault member label and automatic I/O flight log' 45
    $ctx.Notes.Add("Injected member I/O surfaced to writer: $ioFailure")
    if ($offline) {
        Set-Disk -Number $diskNumber -IsOffline $false
        $offline = $false
    }
    Stop-TrayGui $gui 'fault'
    $gui = $null
} catch { $failure = $_ }
finally {
    foreach ($process in $ctx.Processes) {
        try { Stop-OwnedProcess $process }
        catch { $ctx.Critical.Add($_.Exception.Message) }
    }
    try { if ($watch) { Assert-WindowWatch $watch } }
    catch { $ctx.Critical.Add($_.Exception.Message) }
    try {
        if ($restoreMemberAcl) { Invoke-VerificationCommand icacls.exe @($member,'/remove:d',$sid) | Out-Null }
    } catch { $ctx.Critical.Add("Could not restore member ACL: $($_.Exception.Message)") }
    try {
        if ($localMemberCreated) {
            if ([IO.Path]::GetDirectoryName([IO.Path]::GetFullPath($member)) -ne $stage) {
                throw "Local member is outside the phase directory: $member"
            }
            Remove-Item -LiteralPath $member -Recurse -Force -ErrorAction Stop
        }
    } catch { $ctx.Critical.Add("Could not remove local member: $($_.Exception.Message)") }
    try { if ($offline) { Set-Disk -Number $diskNumber -IsOffline $false } }
    catch { $ctx.Critical.Add($_.Exception.Message) }
    try { if ($attached) { Dismount-DiskImage -ImagePath $vhd | Out-Null } }
    catch { $ctx.Critical.Add($_.Exception.Message) }
    $env:LOCALAPPDATA = $originalLocal
}
if ($failure) { throw $failure }
