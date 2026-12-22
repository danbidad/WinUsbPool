$source = Join-Path $ctx.Stage 'reference'
New-VerificationData $source 16 1
$expected = @(Get-TreeHashes $source)
Write-VerificationJson $expected (Join-Path $ctx.Stage 'reference.hashes.json')
$daemon = Start-TestDaemon 'engine' -AllowSharedDeviceForTest
$cells = foreach ($layout in @('raid0-1','raid0-2','raid0-4','raid5-3','raid5-4','raid5-8')) {
    $mode, $count = $layout -split '-'
    foreach ($cache in @('write-back','write-through')) {
        foreach ($l2 in @(0,128)) {
            @{ Mode=$mode; Count=[int]$count; Cache=$cache; L2=$l2 }
        }
    }
}
foreach ($cell in $cells) {
    $layout = "$($cell.Mode)-$($cell.Count)"
    $tag = "$layout-$($cell.Cache)-$($cell.L2)"
    $pool = New-PoolFixture -Tag $tag @cell
    $poolArgs = Get-PoolArguments $pool
    $info = (Invoke-Cli (@('info') + $poolArgs)) -join ' '
    if ($info -notmatch 'Format version: 6\b' -or $info -notmatch 'Compression: none' -or
        $info -notmatch ('Cache mode: ' + $pool.Cache)) { throw "Persisted settings differ for $tag" }
    Mount-TestDaemon $daemon $pool
    $root = $pool.Drive + '\'
    $data = $root + 'data'
    Copy-VerificationData $source $data
    $sparse = [IO.File]::Create($root + 'sparse.bin')
    try {
        $sparse.Position = 16MB
        $sparse.WriteByte(237)
        $sparse.Position = 8MB
        if ($sparse.ReadByte() -ne 0) { throw 'Sparse gap did not read as zero' }
        $sparse.Position = 16MB
        if ($sparse.ReadByte() -ne 237) { throw 'Sparse tail mismatch' }
        $sparse.SetLength(8MB)
    } finally { $sparse.Dispose() }
    if ((Get-Item -LiteralPath ($root + 'sparse.bin')).Length -ne 8MB) { throw 'Truncate did not set expected length' }
    $baseline = Join-Path $data 'boundary-262145.bin'
    [WupVerification]::VerifyConcurrentIo(($root + 'concurrent'),$baseline,[IO.File]::ReadAllBytes($baseline))
    Assert-TreeHashes $expected $data "$tag-mounted"
    Dismount-TestDaemon $daemon $pool
    if ($layout -eq 'raid5-4' -and $cell.Cache -eq 'write-back' -and $cell.L2 -eq 128) {
        Damage-PoolSlab $pool.Roots[0]
        Test-PoolScrubRepair $pool
        Invoke-Cli (@('snapshot-meta') + $poolArgs) | Out-Null
        $present = @($pool.Roots[0],$pool.Roots[2]) -join ','
        $errorText = (Invoke-Cli @('rebuild','--disks',$present,'--meta',(Join-Path $ctx.Stage 'two-missing'),'--dry-run') @(0,1)) -join ' '
        foreach ($id in @(1,3)) {
            if ($errorText -notmatch "ID $id, label: unavailable") { throw "Rebuild omitted missing ID $id and label" }
        }
        if ($errorText -notmatch 'Unprotected stripes: [1-9]' -and $errorText -notmatch 'Lost bytes: [1-9]') { throw 'Rebuild omitted unprotected stripes and lost bytes' }
        if ([IO.File]::Exists((Join-Path (Join-Path $ctx.Stage 'two-missing') 'meta_core.db'))) { throw 'Dry run wrote two-missing metadata' }
        Move-LostPoolMetadata $pool
        $rebuild = @('rebuild','--meta',$pool.Meta,'--disks',($pool.Roots -join ','),'--json')
        Invoke-Cli ($rebuild + '--dry-run') | Set-Content -Encoding UTF8 -LiteralPath (Join-Path $ctx.Stage 'rebuild-preview.json')
        if ([IO.File]::Exists((Join-Path $pool.Meta 'meta_core.db'))) { throw 'Dry run wrote metadata' }
        Invoke-Cli $rebuild | Set-Content -Encoding UTF8 -LiteralPath (Join-Path $ctx.Stage 'rebuild.json')
        Invoke-Cli (@('compact','--threshold-pct','30','--allow-shared-device-for-test') + $poolArgs) | Out-Null
        Test-DegradedPoolWrite $daemon $pool 0 $source
        $replacement = Join-Path $ctx.Stage 'replacement'
        $pool.Roots = @($pool.Roots[1..3])
        Invoke-Cli (@('replace-member','--member-id','0','--new-disk',$replacement,'--allow-shared-device-for-test') + (Get-PoolArguments $pool)) | Out-Null
        $pool.Roots = @($replacement) + $pool.Roots
    }
    Invoke-Cli (@('scrub','--verify-only') + (Get-PoolArguments $pool)) | Out-Null
    Mount-TestDaemon $daemon $pool
    Assert-TreeHashes $expected $data "$tag-reopened"
    if ($cell.L2 -eq 128 -and (($layout -eq 'raid0-4' -and $cell.Cache -eq 'write-back') -or
        ($layout -eq 'raid0-2' -and $cell.Cache -eq 'write-through'))) {
        $payload = Join-Path $source 'big.bin'
        $bytes = [IO.File]::ReadAllBytes($payload)
        $payloadHash = (Get-FileHash -LiteralPath $payload -Algorithm SHA256).Hash
        if ($layout -eq 'raid0-4') {
            # Reopen the existing WriteBack file to exercise FlushSlow.
            $replay = $root + 'replay.bin'
            [IO.File]::Create($replay).Dispose()
            $stream = [IO.File]::Open($replay, [IO.FileMode]::Open, [IO.FileAccess]::ReadWrite)
        } else {
            # WriteThrough uses FlushSlow even for a newly created file.
            $replay = $root + 'wt-replay.bin'
            $stream = [IO.File]::Create($replay)
        }
        try {
            $stream.Write($bytes,0,$bytes.Length)
            $stream.Flush($true)
            Stop-OwnedProcess $daemon.Process
        }
        finally { $stream.Dispose() }
        Wait-Verification { ![IO.Directory]::Exists($root) } 'mount cleanup after forced daemon termination'
        $daemon = Start-TestDaemon "engine-replay-$tag" -AllowSharedDeviceForTest
        Mount-TestDaemon $daemon $pool
        if ((Get-FileHash -LiteralPath $replay -Algorithm SHA256).Hash -ne $payloadHash) { throw "SHA-256 crash replay mismatch for $tag" }
        if ($layout -eq 'raid0-4') { Assert-TreeHashes $expected $data "$tag-crash-replayed" }
    }
    Dismount-TestDaemon $daemon $pool
}
Stop-TestDaemon $daemon
$oldStack = $env:RUST_MIN_STACK
try {
    $env:RUST_MIN_STACK = '4194304'
    Invoke-VerificationCommand cargo @('test','-p','usbpool-core','--test','v6') | Out-Null
} finally { $env:RUST_MIN_STACK = $oldStack }
