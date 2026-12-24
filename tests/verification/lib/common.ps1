function Initialize-VerificationNative {
    if ('WupVerification' -as [type]) { return }
    Add-Type -TypeDefinition @"
using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.IO;
using Microsoft.Win32.SafeHandles;
public sealed class WupVerification {
    [DllImport("kernel32.dll", CharSet=CharSet.Unicode, SetLastError=true)]
    static extern bool GetDiskFreeSpaceEx(string root, out ulong available, out ulong total, out ulong free);
    [DllImport("winsqlite3.dll")]
    static extern int sqlite3_open_v2(byte[] file, out IntPtr db, int flags, IntPtr vfs);
    [DllImport("winsqlite3.dll")]
    static extern int sqlite3_prepare_v2(IntPtr db, byte[] sql, int size, out IntPtr stmt, IntPtr tail);
    [DllImport("winsqlite3.dll")] static extern int sqlite3_step(IntPtr stmt);
    [DllImport("winsqlite3.dll")] static extern long sqlite3_column_int64(IntPtr stmt, int column);
    [DllImport("winsqlite3.dll")] static extern int sqlite3_finalize(IntPtr stmt);
    [DllImport("winsqlite3.dll")] static extern int sqlite3_close(IntPtr db);

    public static long DbScalar(string path, string sql) {
        IntPtr db, stmt = IntPtr.Zero;
        int code = sqlite3_open_v2(Encoding.UTF8.GetBytes(path + "\0"), out db, 1, IntPtr.Zero);
        try {
            if (code != 0) throw new IOException("SQLite read-only open failed: " + code);
            code = sqlite3_prepare_v2(db, Encoding.UTF8.GetBytes(sql + "\0"), -1, out stmt, IntPtr.Zero);
            if (code != 0) throw new IOException("SQLite prepare failed: " + code);
            code = sqlite3_step(stmt);
            if (code != 100) throw new IOException("SQLite query returned no row: " + code);
            return sqlite3_column_int64(stmt, 0);
        } finally {
            if (stmt != IntPtr.Zero) sqlite3_finalize(stmt);
            if (db != IntPtr.Zero) sqlite3_close(db);
        }
    }

    public static Task FlushForCrash(FileStream stream) {
        return Task.Run(() => stream.Flush(true));
    }

    public static ulong[] VolumeSpace(string root) {
        ulong available, total, free;
        if (!GetDiskFreeSpaceEx(root, out available, out total, out free))
            throw new Win32Exception(Marshal.GetLastWin32Error());
        return new ulong[] { total, free };
    }

    const int GWL_EXSTYLE = -20;
    const int DWMWA_CLOAKED = 14;
    const int WS_EX_TOOLWINDOW = 0x00000080;
    const int WS_EX_NOACTIVATE = 0x08000000;

    [StructLayout(LayoutKind.Sequential)]
    struct Rect {
        public int Left, Top, Right, Bottom;
    }

    [DllImport("user32.dll")] public static extern IntPtr GetForegroundWindow();
    [DllImport("user32.dll")] public static extern bool IsWindowVisible(IntPtr window);
    [DllImport("user32.dll")] static extern uint GetWindowThreadProcessId(IntPtr window, out uint pid);
    [DllImport("user32.dll", CharSet=CharSet.Unicode)]
    static extern int GetClassName(IntPtr window, StringBuilder className, int capacity);
    [DllImport("user32.dll", CharSet=CharSet.Unicode)]
    static extern int GetWindowText(IntPtr window, StringBuilder title, int capacity);
    [DllImport("user32.dll")] static extern bool GetWindowRect(IntPtr window, out Rect rect);
    [DllImport("user32.dll", CharSet=CharSet.Unicode)]
    static extern int GetWindowLong(IntPtr window, int index);
    [DllImport("dwmapi.dll")]
    static extern int DwmGetWindowAttribute(IntPtr window, int attribute, out int value, int size);
    delegate bool WindowCallback(IntPtr window, IntPtr param);
    [DllImport("user32.dll")] static extern bool EnumWindows(WindowCallback callback, IntPtr param);
    [DllImport("kernel32.dll")] public static extern uint SetThreadExecutionState(uint flags);
    [DllImport("kernel32.dll", CharSet=CharSet.Unicode, SetLastError=true)]
    static extern SafeFileHandle CreateFile(string path, uint access, uint share, IntPtr security, uint disposition, uint flags, IntPtr template);
    [DllImport("kernel32.dll", SetLastError=true)]
    static extern bool ReadFile(SafeFileHandle handle, IntPtr buffer, uint size, out uint read, IntPtr overlap);
    [DllImport("kernel32.dll", SetLastError=true)]
    static extern IntPtr VirtualAlloc(IntPtr address, UIntPtr size, uint allocationType, uint protect);
    [DllImport("kernel32.dll")] static extern bool VirtualFree(IntPtr address, UIntPtr size, uint freeType);

    public static void VerifyUnbuffered(string path, byte[] expected) {
        IntPtr buffer = VirtualAlloc(IntPtr.Zero, (UIntPtr)65536, 0x3000, 4);
        if (buffer == IntPtr.Zero) throw new Win32Exception();
        try {
            using (var handle = CreateFile(path, 0x80000000, 7, IntPtr.Zero, 3, 0x20000000, IntPtr.Zero)) {
                if (handle.IsInvalid) throw new Win32Exception();
                uint read;
                if (!ReadFile(handle, buffer, 65536, out read, IntPtr.Zero)) throw new Win32Exception();
                if (read != expected.Length) throw new InvalidOperationException("Unbuffered read length mismatch");
                var actual = new byte[read];
                Marshal.Copy(buffer, actual, 0, actual.Length);
                for (int i = 0; i < actual.Length; ++i)
                    if (actual[i] != expected[i]) throw new InvalidOperationException("Unbuffered read content mismatch");
            }
        } finally { VirtualFree(buffer, UIntPtr.Zero, 0x8000); }
    }
    public static void VerifyConcurrentIo(string directory, string baseline, byte[] expected) {
        Directory.CreateDirectory(directory);
        Parallel.For(0, 24, i => {
            var file = Path.Combine(directory, i + ".bin");
            File.WriteAllBytes(file, expected);
            foreach (var path in new[] { file, baseline }) {
                var read = File.ReadAllBytes(path);
                if (read.Length != expected.Length) throw new IOException("Concurrent read length mismatch");
                for (int offset = 0; offset < read.Length; ++offset)
                    if (read[offset] != expected[offset]) throw new IOException("Concurrent read content mismatch");
            }
        });
        Parallel.For(0, 24, i => File.Delete(Path.Combine(directory, i + ".bin")));
        Directory.Delete(directory);
    }
    readonly HashSet<uint> watched = new HashSet<uint>();
    readonly HashSet<string> violations = new HashSet<string>();
    readonly ManualResetEvent stop = new ManualResetEvent(false);
    readonly Thread worker;
    readonly IntPtr foreground = GetForegroundWindow();

    public WupVerification() {
        worker = new Thread(Sample);
        worker.IsBackground = true;
        worker.Start();
    }

    public void Track(int pid) { lock (watched) watched.Add((uint)pid); }
    void Sample() {
        do {
            lock (watched) {
                IntPtr active = GetForegroundWindow();
                if (active != foreground && active != IntPtr.Zero) {
                    uint activePid;
                    GetWindowThreadProcessId(active, out activePid);
                    if (watched.Contains(activePid)) {
                        var cls = new StringBuilder(256);
                        GetClassName(active, cls, cls.Capacity);
                        var title = new StringBuilder(512);
                        GetWindowText(active, title, title.Capacity);
                        violations.Add("Foreground stolen by watched PID " + activePid + " (HWND " + active + ", Class='" + cls + "', Title='" + title + "')");
                    }
                }
                EnumWindows(delegate(IntPtr window, IntPtr unused) {
                    uint owner;
                    GetWindowThreadProcessId(window, out owner);
                    if (!watched.Contains(owner) || !IsWindowVisible(window)) return true;

                    int cloaked;
                    if (DwmGetWindowAttribute(window, DWMWA_CLOAKED, out cloaked, sizeof(int)) == 0 && cloaked != 0)
                        return true;

                    var className = new StringBuilder(256);
                    GetClassName(window, className, className.Capacity);
                    string windowClass = className.ToString();
                    Rect rect;
                    bool hasRect = GetWindowRect(window, out rect);
                    int width = rect.Right - rect.Left;
                    int height = rect.Bottom - rect.Top;
                    int exStyle = GetWindowLong(window, GWL_EXSTYLE);
                    const int internalWindowStyles = WS_EX_TOOLWINDOW | WS_EX_NOACTIVATE;
                    if ((windowClass == "Tao Thread Event Target" || windowClass == "io.winusbpool.app-sic") &&
                        (exStyle & internalWindowStyles) == internalWindowStyles &&
                        hasRect && width <= 16 && height <= 16)
                        return true;

                    var title = new StringBuilder(512);
                    GetWindowText(window, title, title.Capacity);
                    violations.Add(string.Format("Visible HWND {0}, PID {1}, Class='{2}', Title='{3}', Rect={4}x{5}, Ex=0x{6:X8}",
                        window, owner, windowClass, title, width, height, exStyle));
                    return true;
                }, IntPtr.Zero);
            }
        } while (!stop.WaitOne(15));
    }
    public string[] Finish() {
        stop.Set();
        worker.Join();
        stop.Dispose();
        return new List<string>(violations).ToArray();
    }
}
"@
}

function Write-VerificationJson($Value, [string]$Path) {
    [IO.File]::WriteAllText($Path, (ConvertTo-Json -InputObject $Value -Depth 20), [Text.UTF8Encoding]::new($false))
}

function Invoke-VerificationCommand([string]$Exe, [string[]]$Arguments, [int[]]$Expected = @(0)) {
    Write-Host "$Exe $($Arguments -join ' ')"
    $commandPath = Get-Command $Exe -CommandType Application -ErrorAction Stop | Select-Object -First 1 -ExpandProperty Source
    $ErrorActionPreference = 'Continue'
    $old = [Console]::OutputEncoding
    try {
        [Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
        $global:LASTEXITCODE = $null
        $output = @(& $commandPath @Arguments 2>&1 | ForEach-Object { [string]$_ })
        $code = $global:LASTEXITCODE
    } finally { [Console]::OutputEncoding = $old }
    $output | Add-Content -LiteralPath (Join-Path $ctx.Stage 'commands.log') -Encoding UTF8
    if ($null -eq $code -or $code -notin $Expected) { throw "Exit $code from $Exe $($Arguments -join ' '). See commands.log." }
    $output
}

function Invoke-Cli([string[]]$Arguments, [int[]]$Expected = @(0)) {
    Invoke-VerificationCommand $ctx.Cli $Arguments $Expected
}

function Wait-Verification([scriptblock]$Condition, [string]$Description, [int]$Seconds = 30) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    do {
        if (& $Condition) { return }
        Start-Sleep -Milliseconds 150
    } while ($timer.Elapsed.TotalSeconds -lt $Seconds)
    throw [TimeoutException]::new("Timed out: $Description")
}

function Start-VerificationProcess([string]$Exe, [string[]]$Arguments, [string]$Tag) {
    $quoted = foreach ($argument in $Arguments) {
        '"' + (($argument -replace '(\\*)"', '$1$1\"') -replace '(\\+)$', '$1$1') + '"'
    }
    $options = @{
        FilePath=$Exe; ArgumentList=($quoted -join ' '); PassThru=$true; WindowStyle='Hidden'; WorkingDirectory=$ctx.Repo
        RedirectStandardOutput=(Join-Path $ctx.Stage "$Tag.stdout.log")
        RedirectStandardError=(Join-Path $ctx.Stage "$Tag.stderr.log")
    }
    $process = Start-Process @options
    $null = $process.Handle
    $ctx.Processes.Add($process)
    $process
}

function Stop-OwnedProcess($Process) {
    $Process.Refresh()
    if (!$Process.HasExited) { $Process.Kill(); $Process.WaitForExit() }
}

function Get-FreeMountPoint {
    $used = @([Environment]::GetLogicalDrives()) + @(Get-PSDrive -PSProvider FileSystem | ForEach-Object { "$($_.Name):\" })
    foreach ($letter in ('YXWVUTSRQPONMLKJIH').ToCharArray()) {
        if (('{0}:\' -f $letter) -notin $used) { return ('{0}:' -f $letter) }
    }
    throw 'No free drive letter'
}

function Get-TreeHashes([string]$Root, [switch]$SampleLargeFiles) {
    $rootPath = $Root.TrimEnd('\') + '\'
    $pending = [Collections.Generic.Stack[string]]::new()
    $pending.Push($rootPath)
    $records = while ($pending.Count) {
        foreach ($path in [IO.Directory]::GetFileSystemEntries($pending.Pop())) {
            $name = $path.Substring($rootPath.Length)
            if ([IO.Path]::GetFileName($path) -eq 'System Volume Information') { continue }
            $attributes = [IO.File]::GetAttributes($path)
            if ($attributes -band [IO.FileAttributes]::ReparsePoint) { throw "Reparse point in hash tree: $path" }
            if ($attributes -band [IO.FileAttributes]::Directory) {
                [pscustomobject]@{Path=$name; Type='Directory'; Length=0; SHA256=''}
                $pending.Push($path)
                continue
            }
            $stream = [IO.File]::OpenRead($path)
            try {
                $sha = [Security.Cryptography.SHA256]::Create()
                try {
                    $length = $stream.Length
                    if ($SampleLargeFiles -and $length -gt 1MB) {
                        $sample = New-Object byte[] 128KB
                        $reader = [IO.BinaryReader]::new($stream,[Text.Encoding]::UTF8,$true)
                        try {
                            $first = $reader.ReadBytes(64KB)
                            $stream.Position = $length - 64KB
                            $last = $reader.ReadBytes(64KB)
                            if ($first.Length -ne 64KB -or $last.Length -ne 64KB) { throw "Short sample read: $path" }
                            [Array]::Copy($first,0,$sample,0,64KB)
                            [Array]::Copy($last,0,$sample,64KB,64KB)
                            $digest = $sha.ComputeHash($sample)
                        } finally { $reader.Dispose() }
                    } else { $digest = $sha.ComputeHash($stream) }
                    $hash = [BitConverter]::ToString($digest).Replace('-','')
                }
                finally { $sha.Dispose() }
                $record = [ordered]@{Path=$name; Type='File'; Length=$length; SHA256=$hash}
                if ($SampleLargeFiles) { $record.LastWriteUtcTicks = [IO.File]::GetLastWriteTimeUtc($path).Ticks }
                [pscustomobject]$record
            } finally { $stream.Dispose() }
        }
    }
    $records | Sort-Object Path -CaseSensitive
}

function Assert-TreeHashes([object[]]$Expected, [string]$Root, [string]$Tag, [switch]$SampleLargeFiles) {
    $actual = @(Get-TreeHashes $Root -SampleLargeFiles:$SampleLargeFiles)
    Write-VerificationJson $actual (Join-Path $ctx.Stage "$Tag.hashes.json")
    if ((ConvertTo-Json -InputObject $Expected -Compress) -cne (ConvertTo-Json -InputObject $actual -Compress)) {
        throw "SHA-256 tree mismatch at $Root ($Tag)"
    }
}

function New-VerificationData([string]$Root, [int]$Small, [int]$BigMiB) {
    [IO.Directory]::CreateDirectory($Root) | Out-Null
    $random = [Random]::new(1926)
    foreach ($size in @(0,1,4095,4096,4097,262143,262144,262145,1048613)) {
        $bytes = New-Object byte[] $size
        $random.NextBytes($bytes)
        [IO.File]::WriteAllBytes((Join-Path $Root "boundary-$size.bin"), $bytes)
    }
    $smallPath = Join-Path $Root '한글 파일'
    [IO.Directory]::CreateDirectory($smallPath) | Out-Null
    $bytes = New-Object byte[] 4096
    for ($i = 0; $i -lt $Small; $i++) {
        $random.NextBytes($bytes)
        [IO.File]::WriteAllBytes((Join-Path $smallPath ('case-{0:D4}.bin' -f $i)), $bytes)
    }
    $stream = [IO.File]::Create((Join-Path $Root 'big.bin'))
    try {
        $bytes = New-Object byte[] 1MB
        for ($i = 0; $i -lt $BigMiB; $i++) { $random.NextBytes($bytes); $stream.Write($bytes,0,$bytes.Length) }
    } finally { $stream.Dispose() }
}

function Copy-VerificationData([string]$Source, [string]$Destination) {
    New-Item -ItemType Directory -Force -Path $Destination | Out-Null
    Get-ChildItem -LiteralPath $Source -Force | Copy-Item -Destination $Destination -Recurse -Force
}

function Get-SystemRecordId {
    (Get-WinEvent -LogName System -MaxEvents 1 -ErrorAction Stop).RecordId
}

function Get-StorageEvents([long]$After) {
    $query = "*[System[EventRecordID > $After]]"
    $errors = @()
    $events = @(Get-WinEvent -LogName System -FilterXPath $query -ErrorAction SilentlyContinue -ErrorVariable +errors)
    foreach ($failure in $errors) {
        if ($failure.FullyQualifiedErrorId -notlike 'NoMatchingEventsFound*') { throw $failure }
    }
    $events | Where-Object {
        ($_.ProviderName -eq 'disk' -and $_.Id -eq 51) -or ($_.ProviderName -match 'exfat' -and $_.Id -eq 141) -or
        ($_.ProviderName -match '(^|-)Ntfs$' -and $_.Id -in @(50,55,98,130,137,140) -and $_.Level -le 3) -or
        ($_.Id -eq 1110 -and $_.Level -le 2) -or
        ($_.ProviderName -match 'USBHUB3|USBXHCI' -and ($_.Level -le 3 -or $_.Message -match 'reset|재설정'))
    } | Select-Object RecordId, TimeCreated, ProviderName, Id, Message
}

function Write-VerificationReport {
    Write-VerificationJson @($ctx.Results.ToArray()) (Join-Path $ctx.Out 'report.json')
    $lines = @('# WinUsbPool verification', '', '| Phase | Result | Seconds | Bucket | Artifacts |', '| --- | --- | ---: | --- | --- |')
    foreach ($row in $ctx.Results) {
        $lines += "| $($row.Phase) | $($row.Status) | $($row.Seconds) | $($row.Bucket) | $($row.Artifacts) |"
    }
    foreach ($row in $ctx.Results) {
        $lines += '', "## Phase $($row.Phase)"
        if ($row.Error) { $lines += $row.Error }
        foreach ($event in $row.Events) { $lines += "- $($event.TimeCreated) $($event.ProviderName) $($event.Id), record $($event.RecordId)" }
        foreach ($note in $row.Notes) { $lines += "- $note" }
    }
    $lines | Set-Content -LiteralPath (Join-Path $ctx.Out 'report.md') -Encoding UTF8
}

function New-PoolFixture([string]$Tag, [int]$Count, [string]$Mode='raid5', [string]$Cache='write-back', [int]$L2=128, [string[]]$Roots, [string]$Name=$Tag, [string]$Meta=(Join-Path $ctx.Stage "$Tag-meta"), [int]$ReservePct = -1, [uint64]$MemberQuotaMb) {
    $local = !$Roots
    if ($local) { $Roots = @(1..$Count | ForEach-Object { Join-Path $ctx.Stage "$Tag-member-$_" }) }
    $params = @('init','--name',$Name,'--mode',$Mode,'--cache-mode',$Cache,'--format-version','6','--compression','none','--cache-mb',"$L2",
        '--ram-cache-mb','32','--meta',$meta,'--disks',($Roots -join ','))
    if ($local) { $params += '--allow-shared-device-for-test' }
    if ($ReservePct -ge 0) { $params += @('--reserve-pct', "$ReservePct") }
    elseif ($local) { $params += @('--reserve-pct', '0') }
    if ($MemberQuotaMb) { $params += @('--member-quota-mb', "$MemberQuotaMb") }
    $out = (Invoke-Cli $params) -join [Environment]::NewLine
    if ($out -notmatch '(?m)^Pool ID: ([a-f0-9-]+)') { throw "Missing pool ID in init output for $Tag" }
    [pscustomobject]@{ Tag=$Tag; Name=$Name; Id=$Matches[1]; Meta=$meta; Roots=$Roots; Mode=$Mode; Cache=$Cache; L2=$L2; Drive=(Get-FreeMountPoint) }
}

function Get-PoolArguments($Pool) {
    '--meta', $Pool.Meta, '--disks', ($Pool.Roots -join ',')
}

function Start-TestDaemon([string]$Tag, [switch]$AllowSharedDeviceForTest) {
    $pipe = 'winusbpool-test-' + [Guid]::NewGuid().ToString('N')
    $address = '\\.\pipe\' + $pipe
    $daemonArgs = @('daemon','--pipe',$address)
    if ($AllowSharedDeviceForTest) { $daemonArgs += '--allow-shared-device-for-test' }
    $process = Start-VerificationProcess $ctx.Cli $daemonArgs $Tag
    Wait-Verification {
        $client = [IO.Pipes.NamedPipeClientStream]::new('.', $pipe, [IO.Pipes.PipeDirection]::InOut)
        try { $client.Connect(100); $true } catch [TimeoutException] { $false } finally { $client.Dispose() }
    } 'isolated daemon pipe'
    Invoke-Cli @('daemon-ping','--pipe',$address) | Out-Null
    [pscustomobject]@{ Pipe=$pipe; Address=$address; Process=$process }
}

function Invoke-DaemonRequest($Daemon, $Request) {
    $client = [IO.Pipes.NamedPipeClientStream]::new('.', $Daemon.Pipe, [IO.Pipes.PipeDirection]::InOut)
    $encoding = [Text.UTF8Encoding]::new($false)
    try {
        $client.Connect(3000)
        $writer = [IO.StreamWriter]::new($client,$encoding,4096,$true)
        $reader = [IO.StreamReader]::new($client,$encoding,$false,4096,$true)
        try {
            $writer.WriteLine((ConvertTo-Json -InputObject $Request -Depth 8 -Compress))
            $writer.Flush()
            $pending = $reader.ReadLineAsync()
            if (!$pending.Wait(60000)) { throw [TimeoutException]::new('Daemon response timed out') }
            $response = ConvertFrom-Json $pending.Result
            if ($response.Error) { throw $response.Error.message }
            $response
        } finally { $reader.Dispose(); $writer.Dispose() }
    } finally { $client.Dispose() }
}

function Mount-TestDaemon($Daemon, $Pool, [switch]$Network, [switch]$Degraded, [switch]$ReadOnly) {
    $request = @{Mount=@{
        pool_id=$Pool.Id; mount_point=$Pool.Drive; members=@($Pool.Roots); meta_dir=$Pool.Meta
        network_mode=[bool]$Network; degraded=[bool]$Degraded; read_only=[bool]$ReadOnly
    }}
    $response = Invoke-DaemonRequest $Daemon $request
    if (!$response.Ok) { throw 'Daemon rejected Mount' }
    Wait-Verification { [IO.Directory]::Exists($Pool.Drive + '\') } "mount $($Pool.Drive)"
}

function Dismount-TestDaemon($Daemon, $Pool, [switch]$Fast, [switch]$Cancel) {
    $params = @('daemon-unmount',$Pool.Id,'--pipe',$Daemon.Address,'--request-id',[Guid]::NewGuid().ToString())
    if ($Fast) { $params += '--fast' }
    $out = @(Invoke-Cli $params)
    if (($out -join ' ') -notmatch '(?m)^(\d+) ') { throw 'No daemon job ID' }
    $job = $Matches[1]
    if ($Cancel) { Invoke-Cli @('daemon-cancel-job',$job,'--pipe',$Daemon.Address) | Out-Null }
    Wait-Verification {
        $state = (Invoke-DaemonRequest $Daemon @{JobStatus=@{job_id=$job}}).Job.job
        if ($state.state -eq 'Failed' -or ($state.state -eq 'Cancelled' -and !$Cancel)) {
            throw "Unmount $($state.state): $($state.message)"
        }
        $state.state -eq 'Succeeded' -or ($Cancel -and $state.state -eq 'Cancelled')
    } 'daemon unmount job' 75
    Invoke-Cli @('daemon-job-status',$job,'--pipe',$Daemon.Address) | Out-Null
    Wait-Verification { ![IO.Directory]::Exists($Pool.Drive + '\') } "unmount $($Pool.Drive)"
}

function Stop-TestDaemon($Daemon) {
    Invoke-Cli @('daemon-stop','--pipe',$Daemon.Address) | Out-Null
    if (!$Daemon.Process.WaitForExit(60000)) { throw [TimeoutException]::new('Daemon shutdown timed out') }
    $Daemon.Process.WaitForExit()
    $Daemon.Process.Refresh()
    $exitCode = $Daemon.Process.ExitCode
    if ($null -eq $exitCode) { throw 'Daemon ExitCode unavailable after clean daemon-stop' }
    if ($exitCode -ne 0) { throw "Daemon exit $exitCode" }
}

function Invoke-SpeedSmoke([string]$LiveDir) {
    $values = @{
        WUP_BENCH_SMALL_COUNT='500'; WUP_BENCH_BIG_MIB='128'; WUP_BENCH_SIM_MIB='128'
        WUP_BENCH_BIG2_MIB='0'; WUP_BENCH_LIVE_DIR=$LiveDir; WUP_BENCH_DIR=$null
        WUP_BENCH_USB_SIM='uniform8'; WUP_BENCH_MEMBERS='8'; WUP_BENCH_LIVE_SYNC=$null
    }
    $saved = @{}
    try {
        foreach ($key in $values.Keys) {
            $saved[$key] = [Environment]::GetEnvironmentVariable($key,'Process')
            [Environment]::SetEnvironmentVariable($key,$values[$key],'Process')
        }
        $out = Invoke-VerificationCommand cargo @('run','--release','-p','usbpool-core','--example','wup_speed_bench')
        $out | Set-Content -Encoding UTF8 -LiteralPath (Join-Path $ctx.Stage ('speed-' + $(if ($LiveDir) { 'live' } else { 'sim' }) + '.log'))
        foreach ($line in $out | Where-Object { $_ -match '^BENCH_(LIVE_DONE|BIG_READ|SMALL_CREATE|SIM)' } | Select-Object -First 12) {
            $ctx.Notes.Add($line)
        }
    } finally {
        foreach ($key in $saved.Keys) { [Environment]::SetEnvironmentVariable($key,$saved[$key],'Process') }
    }
}

function Write-GuiRegistration([string]$ConfigPath, $Pool, $Config=@{}) {
    $Config['pools'] = @(@{
        pool_id=$Pool.Id; name=$Pool.Name; meta_dir=$Pool.Meta; mount_point=$Pool.Drive
        mount_mode='disk'; auto_mount=$true; raid_mode=$Pool.Mode; cache_mode=$Pool.Cache
        ram_cache_mb=32; cache_mb=$Pool.L2; compression='none'
    })
    [IO.Directory]::CreateDirectory([IO.Path]::GetDirectoryName($ConfigPath)) | Out-Null
    Write-VerificationJson $Config $ConfigPath
}

function Start-TrayGui([string]$Tag, [string[]]$Flags=@('--tray')) {
    if (Get-Process winusbpool -ErrorAction SilentlyContinue) { throw 'GUI single-instance endpoint is already occupied' }
    $log = Join-Path $env:LOCALAPPDATA 'winusbpool/gui-events.log'
    $started = if ([IO.File]::Exists($log)) { @(Get-Content -LiteralPath $log -Encoding UTF8).Count } else { 0 }
    $gui = Start-VerificationProcess $ctx.Gui $Flags $Tag
    $watch.Track($gui.Id)
    try {
        Wait-Verification { $gui.Refresh(); if ($gui.HasExited) { throw 'GUI exited during startup' }; [IO.File]::Exists($log) -and @(Get-Content -LiteralPath $log -Encoding UTF8).Count -gt $started } 'tray startup event'
    } catch {
        $startupFailure = $_
        try { Stop-OwnedProcess $gui }
        catch { $ctx.Critical.Add($_.Exception.Message) }
        throw $startupFailure
    }
    $gui
}

function Send-TrayControl([string]$Tag, [string]$Flag) {
    $control = Start-VerificationProcess $ctx.Gui @($Flag) $Tag
    $watch.Track($control.Id)
    if (!$control.WaitForExit(10000)) { throw [TimeoutException]::new("GUI control $Flag timed out") }
    if ($control.ExitCode -ne 0) { throw "GUI control $Flag exited $($control.ExitCode)" }
}

function Stop-TrayGui($Gui, [string]$Tag, [int]$TimeoutSec=60) {
    Send-TrayControl "$Tag-exit" '--safe-exit'
    if (!$Gui.WaitForExit($TimeoutSec * 1000)) { throw [TimeoutException]::new("GUI shutdown timed out: $Tag") }
    if ($Gui.ExitCode -ne 0) { throw "GUI exited $($Gui.ExitCode): $Tag" }
    if (Get-Process winusbpool -ErrorAction SilentlyContinue) { throw 'GUI process remained after safe exit' }
}

function Assert-WindowWatch($Watch) {
    $violations = @($Watch.Finish())
    if ($violations.Count) { throw ($violations -join ', ') }
}

function Damage-PoolSlab([string]$Root) {
    $slabs = [IO.Directory]::GetFiles((Join-Path $Root 'data'), 's-*.bin') | Sort-Object
    $slab = $slabs | Where-Object { ([IO.FileInfo]::new($_)).Length -gt 0 } | Select-Object -First 1
    if (!$slab) { throw "No populated slab on $Root" }
    $stream = [IO.File]::Open($slab,[IO.FileMode]::Open,[IO.FileAccess]::ReadWrite,[IO.FileShare]::None)
    try {
        $byte = $stream.ReadByte()
        $stream.Position = 0
        $stream.WriteByte([byte]($byte -bxor 255))
        $stream.Flush($true)
    } finally { $stream.Dispose() }
}



function Move-LostPoolMetadata($Pool) {
    $crc = Join-Path $Pool.Meta 'crc'
    if ([IO.Directory]::Exists($crc)) { [IO.Directory]::Move($crc, "$crc.lost") }
    foreach ($name in @('meta_core.db','stage_v6.db','redo_v6.log','meta_core.db-wal','meta_core.db-shm','stage_v6.db-wal','stage_v6.db-shm')) {
        $path = Join-Path $Pool.Meta $name
        if ([IO.File]::Exists($path)) { [IO.File]::Move($path,"$path.lost") }
    }
}

function Test-PoolScrubRepair($Pool) {
    $arguments = Get-PoolArguments $Pool
    Invoke-Cli (@('scrub','--verify-only') + $arguments) @(1) | Out-Null
    $result = (Invoke-Cli (@('scrub') + $arguments)) -join ' '
    if ($result -notmatch 'repaired: [1-9]\d*') { throw 'Scrub did not repair injected slab corruption' }
    Invoke-Cli (@('scrub','--verify-only') + $arguments) | Out-Null
}

function Test-DegradedPoolWrite($Daemon, $Pool, [int]$MissingIndex, [string]$Source, [scriptblock]$AfterResync) {
    $roots = $Pool.Roots
    $root = $Pool.Drive + '\'
    $expected = @(Get-TreeHashes $Source)
    $payload = Join-Path $Source 'big.bin'
    $target = $root + 'degraded-overwrite.bin'
    $copies = if ($AfterResync) { 2 } else { 1 }
    $buffer = [IO.File]::ReadAllBytes($payload)
    Mount-TestDaemon $Daemon $Pool
    $stream = [IO.File]::Create($target)
    try {
        for ($i=0; $i -lt $copies; $i++) { $stream.Write($buffer,0,$buffer.Length) }
    } finally { $stream.Dispose() }
    Dismount-TestDaemon $Daemon $Pool
    $beforeSlab = if ($AfterResync) { Get-PoolDbScalar $Pool 'SELECT COALESCE(MAX(slab_id),0) FROM slabs' }
    $buffer[0] = $buffer[0] -bxor 255
    try {
        $Pool.Roots = @(for ($i=0; $i -lt $roots.Count; $i++) { if ($i -ne $MissingIndex) { $roots[$i] } })
        Mount-TestDaemon $Daemon $Pool -Degraded
        Assert-TreeHashes $expected ($root + 'data') "$($Pool.Tag)-degraded"
        $stream = [IO.File]::OpenWrite($target)
        try {
            for ($i=0; $i -lt $copies; $i++) { $stream.Write($buffer,0,$buffer.Length) }
            $stream.Flush($true)
        } finally { $stream.Dispose() }
        $overwriteHash = (Get-FileHash -LiteralPath $target).Hash
        $newFile = $root + 'degraded.bin'
        $stream = [IO.File]::Create($newFile)
        try {
            for ($i=0; $i -lt $copies; $i++) { $stream.Write($buffer,0,$buffer.Length) }
            $stream.Flush($true)
        } finally { $stream.Dispose() }
        if ((Get-FileHash -LiteralPath $newFile).Hash -ne $overwriteHash) { throw 'Degraded write SHA-256 mismatch' }
        Dismount-TestDaemon $Daemon $Pool
    } finally { $Pool.Roots = $roots }
    $result = (Invoke-Cli (@('resync') + (Get-PoolArguments $Pool))) -join ' '
    if ($result -notmatch 'Resynchronized rows: [1-9]\d*') { throw 'Resync did not synchronize any rows' }
    if ($AfterResync) { & $AfterResync $beforeSlab }
    Mount-TestDaemon $Daemon $Pool
    Assert-TreeHashes $expected ($root + 'data') "$($Pool.Tag)-resynced"
    if ((Get-FileHash -LiteralPath $newFile).Hash -ne $overwriteHash -or
        (Get-FileHash -LiteralPath $target).Hash -ne $overwriteHash) { throw 'Resync SHA-256 mismatch' }
    Dismount-TestDaemon $Daemon $Pool
}

function Get-PoolDbScalar($Pool, [string]$Sql) {
    [WupVerification]::DbScalar((Join-Path $Pool.Meta 'meta_core.db'), $Sql)
}
