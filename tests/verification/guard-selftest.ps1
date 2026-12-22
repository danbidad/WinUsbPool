$ErrorActionPreference = 'Stop'
. "$PSScriptRoot/lib/usb-guard.ps1"
$cli = Join-Path (Split-Path (Split-Path $PSScriptRoot)) 'target/release/usbpool.exe'
$labels = 1..8 | ForEach-Object { "WUP$_" }
$d = [pscustomobject]@{BusType='USB';is_system_protected=$false;Label='WUP8';disk_partition_count=3;Guid='test-guid';DiskNumber=5;PartitionNumber=2;HealthStatus='Healthy';OperationalStatus='OK'}
foreach ($operation in @('Pool','VolumeFormat','Disk')) {
    $result = Test-WupTarget $d $d -AllowWupLabels $labels -Operation $operation -DryRun
    if ($result.Allowed -ne ($operation -eq 'Pool')) { throw "Unexpected Disk 5 decision: $operation" }
}
foreach ($change in @(@{BusType='SATA'},@{Guid='another'},@{HealthStatus='Warning'},@{is_system_protected=$true},@{disk_partition_count=2},@{PartitionNumber=3})) {
    $current = $d.PSObject.Copy()
    foreach ($key in $change.Keys) { $current.$key = $change[$key] }
    if ((Test-WupTarget $d $current -AllowWupLabels $labels -DryRun).Allowed) { throw "Unsafe mock accepted: $($change.Keys)" }
}
$single = $d.PSObject.Copy()
$single.Label = 'WUP6'
$single.DiskNumber = 6
$single.PartitionNumber = 1
$single.disk_partition_count = 1
if (!(Test-WupTarget $single $single -AllowWupLabels $labels -Operation VolumeFormat -DryRun).Allowed -or
    (Test-WupTarget $single $single -AllowWupLabels $labels -Operation Disk -DryRun).Allowed) {
    throw 'Healthy single-partition USB must allow volume format and deny disk operations'
}
$wrongLabel = $d.PSObject.Copy()
$wrongLabel.Label = 'WUP7'
if ((Test-WupTarget $wrongLabel $wrongLabel -AllowWupLabels $labels -Operation Pool -DryRun).Allowed) {
    throw 'Disk 5 accepted a different WUP label for a pool operation'
}
$wup8Single = $single.PSObject.Copy()
$wup8Single.Label = 'WUP8'
if ((Test-WupTarget $wup8Single $wup8Single -AllowWupLabels $labels -Operation VolumeFormat -DryRun).Allowed) {
    throw 'WUP8 format was allowed on a different, single-partition disk'
}
foreach ($property in @('HealthStatus','OperationalStatus')) {
    $missing = $single.PSObject.Copy()
    $missing.PSObject.Properties.Remove($property)
    if ((Test-WupTarget $missing $single -AllowWupLabels $labels -DryRun).Allowed -or
        (Test-WupTarget $single $missing -AllowWupLabels $labels -DryRun).Allowed) {
        throw "Missing $property was accepted"
    }
}
Write-Host 'Mock guards passed (whole-disk denial and missing health properties included)'
$inventory = @(Get-WupInventory $cli)
$present = @($inventory | Where-Object label -in $labels | Select-Object -ExpandProperty label -Unique | Sort-Object)
if (!$present.Count) { throw 'No WUP volumes found for live read-only verification' }
$targets = @($present | ForEach-Object { Get-WupVolume $cli $_ $inventory })
$reread = @(Assert-WupVolumes $cli $targets $labels -DryRun)
foreach ($volume in $reread) {
    $format = Test-WupTarget $volume $volume -AllowWupLabels $labels -Operation VolumeFormat -DryRun
    if ($volume.Label -eq 'WUP8' -and $format.Allowed) { throw 'Live WUP8 OS format was allowed' }
    Write-Host "$($volume.Label) Disk $($volume.DiskNumber) Part $($volume.PartitionNumber) Pool=True VolumeFormat=$($format.Allowed)"
}
Write-Host "Live read-only guard passed ($($reread.Count) WUP volumes)"
