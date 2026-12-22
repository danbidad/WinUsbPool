function Test-WupTarget {
    [CmdletBinding(SupportsShouldProcess=$true)]
    param(
        [Parameter(Mandatory=$true)] $Target,
        [Parameter(Mandatory=$true)] $Current,
        [Parameter(Mandatory=$true)] [string[]] $AllowWupLabels,
        [ValidateSet('Pool','VolumeFormat','Disk')] [string] $Operation = 'Pool',
        [switch] $DryRun
    )
    $reasons = New-Object System.Collections.Generic.List[string]
    if ($Operation -eq 'Disk') { $reasons.Add('Whole-disk operations are denied') }
    foreach ($item in @($Target, $Current)) {
        if ($item.BusType -ne 'USB') { $reasons.Add('BusType is not USB') }
        if ($item.is_system_protected -ne $false) { $reasons.Add('System protection is set or unknown') }
        if ($item.Label -notmatch '^WUP[1-8]$' -or $item.Label -notin $AllowWupLabels) { $reasons.Add('Label is not explicitly allowed') }
        if ($item.DiskNumber -eq 5 -and ($item.Label -ne 'WUP8' -or $item.PartitionNumber -ne 2)) {
            $reasons.Add('Disk 5 permits pool work only on WUP8 partition 2')
        }
        if ($Operation -ne 'Pool' -and ($item.disk_partition_count -ne 1 -or $item.DiskNumber -eq 5 -or $item.Label -eq 'WUP8')) {
            $reasons.Add('Volume or disk operation requires one partition and excludes Disk 5 and WUP8')
        }
        if ([string]::IsNullOrWhiteSpace([string]$item.Guid) -or $null -eq $item.DiskNumber -or $item.PartitionNumber -lt 1 -or $item.disk_partition_count -lt 1) {
            $reasons.Add('Identity is incomplete')
        }
        if (!$item.PSObject.Properties['HealthStatus'] -or !$item.PSObject.Properties['OperationalStatus'] -or
            $item.HealthStatus -ne 'Healthy' -or $item.OperationalStatus -ne 'OK') {
            $reasons.Add('Volume or disk health is not Healthy / OK')
        }
    }
    foreach ($field in @('Guid','DiskNumber','PartitionNumber','Label','BusType','disk_partition_count','HealthStatus','OperationalStatus','is_system_protected','SerialNumber','DiskUniqueId','Root')) {
        if ([string]$Target.$field -ne [string]$Current.$field) { $reasons.Add("Identity or state changed: $field") }
    }
    [pscustomobject]@{ Allowed = $reasons.Count -eq 0; Operation = $Operation; DryRun = [bool]($DryRun -or $WhatIfPreference); Reasons = @($reasons.ToArray()) }
}

function Get-WupInventory([string]$Cli) {
    if (!(Test-Path -LiteralPath $Cli -PathType Leaf)) { throw "CLI required for read-only inventory: $Cli" }
    $oldEncoding = [Console]::OutputEncoding
    try {
        [Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
        # Volume list already emits JSON and has no --json switch.
        $json = & $Cli volume list
        if ($LASTEXITCODE -ne 0) { throw "volume list exited $LASTEXITCODE" }
        $volumes = $json -join "`n" | ConvertFrom-Json
        $volumes | ForEach-Object { $_ }
    } finally { [Console]::OutputEncoding = $oldEncoding }
}

function Get-WupVolume([string]$Cli, [string]$Label, $Inventory) {
    if ($null -eq $Inventory) { $Inventory = @(Get-WupInventory $Cli) }
    $rows = @($Inventory | Where-Object label -eq $Label)
    if ($rows.Count -ne 1) { throw "Expected one CLI volume with label $Label, found $($rows.Count)" }
    $row = $rows[0]
    if ($null -eq $row.disk_number -or $row.partition_number -lt 1 -or $row.volume_guid -notmatch '^\\\\\?\\Volume\{[0-9a-f-]{36}\}\\$') {
        throw "Incomplete CLI identity for $Label"
    }
    $disk = Get-Disk -Number $row.disk_number -ErrorAction Stop
    $parts = @(Get-Partition -DiskNumber $disk.Number -ErrorAction Stop)
    $part = @($parts | Where-Object PartitionNumber -eq $row.partition_number)
    if ($part.Count -ne 1 -or $row.volume_guid -notin $part[0].AccessPaths) { throw "Partition GUID mismatch for $Label" }
    $part = $part[0]
    $volume = @(Get-Volume -Partition $part -ErrorAction Stop)
    if ($volume.Count -ne 1 -or $volume[0].Path -ne $row.volume_guid -or $volume[0].FileSystemLabel -ne $row.label -or
        [string]$disk.BusType -ne $row.bus_type -or $parts.Count -ne $row.disk_partition_count -or $parts.Count -ne $disk.NumberOfPartitions) {
        throw "Windows and CLI inventory disagree for $Label"
    }
    $volume = $volume[0]
    [pscustomobject]@{
        Label = $row.label
        Guid = $row.volume_guid
        Root = $row.volume_guid
        DiskNumber = $disk.Number
        PartitionNumber = $part.PartitionNumber
        SerialNumber = $disk.SerialNumber
        DiskUniqueId = $disk.UniqueId
        BusType = [string]$disk.BusType
        disk_partition_count = $parts.Count
        HealthStatus = if ($disk.HealthStatus -eq 'Healthy') { [string]$volume.HealthStatus } else { "Disk $($disk.HealthStatus)" }
        OperationalStatus = if (($disk.OperationalStatus -join ',') -in @('Online','OK')) { $volume.OperationalStatus -join ',' } else { "Disk $($disk.OperationalStatus -join ',')" }
        is_system_protected = ($row.is_system_protected -ne $false -or $disk.IsBoot -or $disk.IsSystem -or $disk.IsOffline -or $disk.IsReadOnly -or $part.IsBoot -or $part.IsSystem -or $part.IsReadOnly)
        HubId = $row.usb_hub_id
        Membership = $row.pool_membership
        FileSystem = $volume.FileSystem
        AllocationUnitSize = $volume.AllocationUnitSize
    }
}

function Assert-WupVolumes([string]$Cli, [object[]]$Targets, [string[]]$AllowWupLabels, [string]$Operation = 'Pool', [switch]$DryRun) {
    $inventory = @(Get-WupInventory $Cli)
    foreach ($target in $Targets) {
        $current = Get-WupVolume $Cli $target.Label $inventory
        $decision = Test-WupTarget $target $current -AllowWupLabels $AllowWupLabels -Operation $Operation -DryRun:$DryRun
        if (!$decision.Allowed) { throw "$($target.Label) $Operation denied: $($decision.Reasons -join '; ')" }
        $current
    }
}
