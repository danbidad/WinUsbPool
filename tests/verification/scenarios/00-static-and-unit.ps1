Invoke-VerificationCommand npm.cmd @('--prefix','crates/winusbpool-gui/ui','run','test') | Out-Null
if (!$ctx.SkipBuild) {
    $live = @(Get-Process winusbpool -ErrorAction SilentlyContinue)
    if ($live.Count) {
        if (@($live | Where-Object { !$_.Path }).Count) { throw 'Cannot inspect the running GUI. Run verification with the same user and elevation as the GUI.' }
        if (@($live | Where-Object Path -ne $ctx.Gui).Count) { throw 'A GUI outside this checkout holds the single-instance endpoint' }
        $watch = [WupVerification]::new()
        $failure = $null
        try {
            foreach ($instance in $live) { $watch.Track($instance.Id) }
            Send-TrayControl 'prebuild' '--safe-exit'
            foreach ($instance in $live) {
                try {
                    if (!$instance.WaitForExit(60000)) { $instance.Kill() }
                } catch {
                    throw "Cannot stop GUI PID $($instance.Id). Check that verification and the GUI use the same user and elevation. $($_.Exception.Message)"
                }
                if (!$instance.WaitForExit(5000)) { throw "GUI PID $($instance.Id) remained after termination" }
            }
        } catch { $failure = $_ }
        finally {
            try { Assert-WindowWatch $watch }
            catch { $ctx.Critical.Add($_.Exception.Message) }
        }
        if ($failure) { throw $failure }
        if ($ctx.Critical.Count) { throw $ctx.Critical[0] }
    }
    Invoke-VerificationCommand npm.cmd @('--prefix','crates/winusbpool-gui/ui','run','build') | Out-Null
    Invoke-VerificationCommand cargo @('build','--release','-p','usbpool-cli') | Out-Null
    Copy-Item -LiteralPath $ctx.Cli -Destination (Join-Path (Split-Path $ctx.Cli) 'usbpool-x86_64-pc-windows-msvc.exe') -Force
} else {
    $ctx.Notes.Add('Release and UI builds skipped by -SkipBuild')
}
# Tauri's build script resolves the UI assets and sidecar during workspace checks.
Invoke-VerificationCommand cargo @('check','--workspace','--all-targets') | Out-Null
$stack = $env:RUST_MIN_STACK
try {
    $env:RUST_MIN_STACK = '4194304'
    Invoke-VerificationCommand cargo @('test','--workspace') | Out-Null
} finally { $env:RUST_MIN_STACK = $stack }
if (!$ctx.SkipBuild) {
    Invoke-VerificationCommand cargo @('build','--release','-p','winusbpool-gui') | Out-Null
}
