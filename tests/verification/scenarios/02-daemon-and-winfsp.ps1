$daemon = Start-TestDaemon 'ipc' -AllowSharedDeviceForTest
Invoke-Cli @('daemon-list','--pipe',$daemon.Address) | Out-Null
Invoke-Cli @('daemon-jobs','--pipe',$daemon.Address) | Out-Null
$pool = New-PoolFixture -Tag 'winfsp' -Count 3
$source = Join-Path $ctx.Stage 'reference'
New-VerificationData $source 1000 128
$expected = @(Get-TreeHashes $source)
Write-VerificationJson $expected (Join-Path $ctx.Stage 'reference.hashes.json')
foreach ($network in @($false,$true)) {
    $mode = if ($network) { 'network' } else { 'disk' }
    Mount-TestDaemon $daemon $pool -Network:$network
    $root = $pool.Drive + '\'
    $data = $root + $mode
    Copy-VerificationData $source $data
    Assert-TreeHashes $expected $data "$mode-live"
    $file = Join-Path $data '한글 파일/case-0000.bin'
    $timestamp = [DateTime]::new(2021,2,3,4,5,6,[DateTimeKind]::Utc)
    [IO.File]::SetLastWriteTimeUtc($file,$timestamp)
    if ([IO.File]::GetLastWriteTimeUtc($file.ToUpperInvariant()) -ne $timestamp) { throw "$mode timestamp or case-insensitive lookup mismatch" }
    $aligned = Join-Path $data 'aligned.bin'
    $pattern = New-Object byte[] 65536
    [Random]::new(712).NextBytes($pattern)
    [IO.File]::WriteAllBytes($aligned,$pattern)
    [WupVerification]::VerifyUnbuffered($aligned,$pattern)
    Dismount-TestDaemon $daemon $pool -Fast:$network
}
Mount-TestDaemon $daemon $pool -Network
Dismount-TestDaemon $daemon $pool -Fast:$false -Cancel:$true
Mount-TestDaemon $daemon $pool
$sha = [Security.Cryptography.SHA256]::Create()
try { $alignedHash = [BitConverter]::ToString($sha.ComputeHash($pattern)).Replace('-','') }
finally { $sha.Dispose() }
foreach ($mode in @('disk','network')) {
    $data = $pool.Drive + '\' + $mode
    if ([IO.File]::GetLastWriteTimeUtc((Join-Path $data '한글 파일/case-0000.bin')) -ne $timestamp) { throw "$mode remount timestamp mismatch" }
    $expectedWithAligned = @($expected + [pscustomobject]@{
        Path='aligned.bin'; Type='File'; Length=$pattern.Length
        SHA256=$alignedHash
    } | Sort-Object Path -CaseSensitive)
    Assert-TreeHashes $expectedWithAligned $data "$mode-remount"
}
Dismount-TestDaemon $daemon $pool
Invoke-Cli @('daemon-jobs','--pipe',$daemon.Address) | Out-Null
Stop-TestDaemon $daemon
if (!$ctx.SkipBuild) { Invoke-SpeedSmoke }
else { $ctx.Notes.Add('Benchmark build skipped by -SkipBuild') }
