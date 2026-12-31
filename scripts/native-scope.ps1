# Fixed original-process owner for standalone signing/development commands.
# Dot-source only after verifying this source file's separately supplied pin.
$ErrorActionPreference = 'Stop'
if (-not (Get-Variable -Name SubNativeUnresolvedOwner -Scope Script -ErrorAction SilentlyContinue)) {
    $script:SubNativeUnresolvedOwner = $null
}

function Get-SubNativePin([string]$Path, [long]$Maximum = 536870912) {
    if ($Path -cnotmatch '^[A-Za-z]:[\\/]' -or $Path.Substring(3).Contains(':') -or
        @($Path.Substring(3).Split([char[]]'\\/') | Where-Object { $_ -eq '.' -or $_ -eq '..' }).Count) {
        throw 'A normalized local absolute native tool/evidence path is required.'
    }
    $full = [IO.Path]::GetFullPath($Path)
    $cursor = $full
    $leaf = $true
    while ($cursor) {
        $item = Get-Item -LiteralPath $cursor -Force -ErrorAction Stop
        if (($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0 -or
            ($leaf -and $item.PSIsContainer) -or (-not $leaf -and -not $item.PSIsContainer)) {
            throw 'Native source/evidence route contains a reparse point or unexpected type.'
        }
        $parent = [IO.Path]::GetDirectoryName($cursor.TrimEnd([char[]]'\\/'))
        if (-not $parent) { break }
        $cursor = $parent
        $leaf = $false
    }
    $item = Get-Item -LiteralPath $full -Force
    if ($item.Length -gt $Maximum) { throw 'Native source/evidence byte bound exceeded.' }
    return [pscustomobject]@{path=$full; bytes=$item.Length;
        sha256=(Get-FileHash -LiteralPath $full -Algorithm SHA256).Hash.ToLowerInvariant()}
}

function Assert-SubNativePin([object]$Pin) {
    $actual = Get-SubNativePin $Pin.path
    if ($actual.sha256 -cne $Pin.sha256 -or $actual.bytes -ne $Pin.bytes) { throw 'Original native source/evidence changed.' }
}

function Get-SubNativeDirectory([string]$Path) {
    if ($Path -cnotmatch '^[A-Za-z]:[\\/]' -or $Path.Substring(3).Contains(':') -or
        @($Path.Substring(3).Split([char[]]'\\/') | Where-Object { $_ -eq '.' -or $_ -eq '..' }).Count) {
        throw 'A normalized local absolute native directory is required.'
    }
    $full = [IO.Path]::GetFullPath($Path)
    $cursor = $full
    while ($cursor) {
        $item = Get-Item -LiteralPath $cursor -Force -ErrorAction Stop
        if (-not $item.PSIsContainer -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0) {
            throw 'Native directory route contains a reparse point or unexpected type.'
        }
        $parent = [IO.Path]::GetDirectoryName($cursor.TrimEnd([char[]]'\\/'))
        if (-not $parent) { break }
        $cursor = $parent
    }
    return $full
}

function Read-SubNativeBytes([object]$Pin, [int]$Maximum) {
    if ($Pin.bytes -gt $Maximum) { throw 'Native evidence byte bound.' }
    $stream = [IO.File]::Open($Pin.path,[IO.FileMode]::Open,[IO.FileAccess]::Read,[IO.FileShare]::Read)
    $buffer = [byte[]]::new($Maximum + 1)
    $size = 0
    try {
        while ($size -lt $buffer.Length) {
            $count = $stream.Read($buffer,$size,$buffer.Length - $size)
            if ($count -eq 0) { break }
            $size += $count
        }
    } finally { $stream.Dispose() }
    if ($size -ne $Pin.bytes -or $size -gt $Maximum) { throw 'Original bounded evidence changed.' }
    $bytes = [byte[]]::new($size)
    [Array]::Copy($buffer,$bytes,$size)
    $hash = [Security.Cryptography.SHA256]::Create()
    try { $digest = [BitConverter]::ToString($hash.ComputeHash($bytes)).Replace('-','').ToLowerInvariant() }
    finally { $hash.Dispose() }
    if ($digest -cne $Pin.sha256) { throw 'Original bounded evidence digest changed.' }
    return ,$bytes
}

function Write-SubNativeExclusive([string]$Path, [byte[]]$Bytes) {
    $stream = [IO.File]::Open($Path,[IO.FileMode]::CreateNew,[IO.FileAccess]::Write,[IO.FileShare]::None)
    try { $stream.Write($Bytes,0,$Bytes.Length); $stream.Flush($true) }
    finally { $stream.Dispose() }
}

function Quote-SubNativeArgument([string]$Value) {
    if ($Value.Contains([char]0) -or $Value.Length -gt 32768) { throw 'Native argument bound.' }
    return '"' + [regex]::Replace([regex]::Replace($Value, '(\\*)"', '$1$1\"'), '(\\+)$', '$1$1') + '"'
}

function Get-SubNativeRemaining([long]$Ending) {
    return [int][Math]::Max(0,[Math]::Min(1800000,[Math]::Floor(
        ($Ending - [Diagnostics.Stopwatch]::GetTimestamp()) * 1000.0 / [Diagnostics.Stopwatch]::Frequency)))
}

function Set-SubNativeLogicalFailure([object]$Original, [string]$Reason) {
    if (-not $Original.failure) {
        $Original.failure = $Reason
        $logical = [ordered]@{schema='sub.native-powershell-logical/1'; reason=$Reason;
            original_ending_ticks=$Original.ending; original_pid=$Original.pid; physical_retirement='unresolved'}
        Write-SubNativeExclusive ($Original.prefix + '.logical.json') ([Text.UTF8Encoding]::new($false).GetBytes(
            ($logical | ConvertTo-Json -Depth 4 -Compress)))
        Write-Error -Message "Original native command failed: $Reason; its original owner remains retained." -ErrorAction Continue
    }
}

function Wait-SubNativeUnresolved([object]$Original, [string]$Reason) {
    # This variable and all original Process, buffers and read Tasks remain
    # rooted in this VM. No exception may let this script drop them or begin a
    # later command. A timeout/cancelled reader is not an original wait.
    $script:SubNativeUnresolvedOwner = $Original
    try { Set-SubNativeLogicalFailure $Original $Reason } catch { }
    $held = [Threading.ManualResetEvent]::new($false)
    while ($true) { [void]$held.WaitOne() }
}

function Invoke-SubOriginalPython([object]$Python, [string[]]$Arguments, [string]$Cwd,
    [long]$Ending, [string]$Prefix) {
    if ($script:SubNativeUnresolvedOwner) { throw 'An original native command is unresolved in this VM.' }
    if ((Get-SubNativeRemaining $Ending) -le 0) { throw 'Original native command expired before acquisition.' }
    Assert-SubNativePin $Python
    $start = [Diagnostics.ProcessStartInfo]::new()
    $start.FileName = $Python.path
    $start.Arguments = (@($Arguments | ForEach-Object { Quote-SubNativeArgument $_ }) -join ' ')
    $start.WorkingDirectory = $Cwd
    $start.UseShellExecute = $false
    $start.RedirectStandardOutput = $true
    $start.RedirectStandardError = $true
    $start.CreateNoWindow = $true
    $process = [Diagnostics.Process]::new()
    $process.StartInfo = $start
    $original = [pscustomobject]@{process=$process; prefix=$Prefix; ending=$Ending; failure=$null;
        pid=$null; entered=$false; streams=@{}; root_exit=$false; exit_code=$null; stdout=$null; stderr=$null}
    try {
        # Charge the actual object before Start: an exception after OS creation
        # but before its return cannot be classified as no acquisition.
        $original.entered = $true
        if (-not $process.Start()) { throw 'Original Python acquisition did not return a process.' }
        $original.pid = $process.Id
        foreach ($name in @('stdout','stderr')) {
            $stream = if ($name -ceq 'stdout') { $process.StandardOutput.BaseStream } else { $process.StandardError.BaseStream }
            $buffer = [byte[]]::new(4096)
            $original.streams[$name] = [pscustomobject]@{stream=$stream; buffer=$buffer;
                task=$stream.ReadAsync($buffer,0,$buffer.Length); bytes=[IO.MemoryStream]::new(); eof=$false; observed=0L}
        }
        while (@($original.streams.Values | Where-Object { -not $_.eof }).Count) {
            $pending = @($original.streams.Values | Where-Object { -not $_.eof })
            [Threading.Tasks.Task[]]$tasks = @($pending | ForEach-Object { $_.task })
            $remaining = Get-SubNativeRemaining $Ending
            if ($remaining -le 0) { Set-SubNativeLogicalFailure $original 'original_deadline' }
            $wait = if ($original.failure) { -1 } else { $remaining }
            $index = [Threading.Tasks.Task]::WaitAny($tasks,$wait)
            if ($index -lt 0) { Set-SubNativeLogicalFailure $original 'original_deadline'; continue }
            $reader = $pending[$index]
            $count = $reader.task.GetAwaiter().GetResult()
            if ($count -eq 0) { $reader.eof=$true; continue }
            $reader.observed += $count
            if ($reader.bytes.Length + $count -le 262144) { $reader.bytes.Write($reader.buffer,0,$count) }
            else { Set-SubNativeLogicalFailure $original 'diagnostic_output_limit' }
            $reader.task = $reader.stream.ReadAsync($reader.buffer,0,$reader.buffer.Length)
        }
        if (-not $process.WaitForExit((Get-SubNativeRemaining $Ending))) {
            Set-SubNativeLogicalFailure $original 'original_deadline'
            $process.WaitForExit()
        }
        $original.root_exit = $true
        $original.exit_code = $process.ExitCode
        $original.stdout = $original.streams.stdout.bytes.ToArray()
        $original.stderr = $original.streams.stderr.bytes.ToArray()
        Write-SubNativeExclusive ($Prefix + '.stdout') $original.stdout
        Write-SubNativeExclusive ($Prefix + '.stderr') $original.stderr
        Assert-SubNativePin $Python
        return $original
    } catch {
        Wait-SubNativeUnresolved $original ('original_owner_observation:' + $_.Exception.GetType().Name)
    }
}

function Close-SubOriginalPython([object]$Original) {
    if (-not $Original.root_exit -or @($Original.streams.Values | Where-Object { -not $_.eof }).Count) {
        Wait-SubNativeUnresolved $Original 'original_wait_or_eof_missing'
    }
    foreach ($stream in $Original.streams.Values) { $stream.stream.Dispose(); $stream.bytes.Dispose() }
    $Original.process.Dispose()
}

function Invoke-SubNativeScope {
    param([Parameter(Mandatory)][string]$Executable, [Parameter(Mandatory)][AllowEmptyCollection()][string[]]$Arguments,
        [Parameter(Mandatory)][string]$Cwd, [Parameter(Mandatory)][string]$Python,
        [Parameter(Mandatory)][string]$PythonSha256, [Parameter(Mandatory)][string]$Owner,
        [Parameter(Mandatory)][string]$OwnerSha256, [Parameter(Mandatory)][string]$Shell,
        [Parameter(Mandatory)][string]$ShellSha256, [Parameter(Mandatory)][string]$Evidence,
        [int]$TimeoutMs=1800000)
    $started = [Diagnostics.Stopwatch]::GetTimestamp()
    if ($TimeoutMs -lt 1 -or $TimeoutMs -gt 1800000) { throw 'Native command timeout bound.' }
    [long]$ending = $started + [long]([Diagnostics.Stopwatch]::Frequency * ($TimeoutMs / 1000.0))
    if ($env:__PYVENV_LAUNCHER__) { throw 'Select an actual unredirected base Python image.' }
    if ([IO.Path]::GetFileName([IO.Path]::GetDirectoryName($Python)) -ieq 'Scripts') {
        throw 'Select the actual base Python image, not a virtual-environment redirector.'
    }
    $pythonPin=Get-SubNativePin $Python
    $ownerPin=Get-SubNativePin $Owner 262144
    $shellPin=Get-SubNativePin $Shell 262144
    $toolPin=Get-SubNativePin $Executable
    foreach ($pair in @(@($pythonPin,$PythonSha256),@($ownerPin,$OwnerSha256),@($shellPin,$ShellSha256))) {
        if ($pair[1] -cnotmatch '^[0-9a-f]{64}$' -or $pair[0].sha256 -cne $pair[1]) { throw 'Native source tool pin mismatch.' }
    }
    $Cwd = Get-SubNativeDirectory $Cwd
    $Evidence = Get-SubNativeDirectory $Evidence
    if ($Arguments.Count -gt 128) { throw 'Bounded native argv required.' }
    $directory = Join-Path $Evidence ('native-scope-' + [Guid]::NewGuid().ToString('N'))
    New-Item -ItemType Directory -Path $directory -ErrorAction Stop | Out-Null
    $clockCode = 'import os,sys,time;assert sys.version_info[:2]==(3,13);print(str(os.getpid())+" "+str(time.monotonic_ns()))'
    $clock = Invoke-SubOriginalPython $pythonPin @('-I','-S','-B','-c',$clockCode) $Cwd $ending (Join-Path $directory 'clock')
    $clockText = [Text.Encoding]::ASCII.GetString($clock.stdout)
    $clockMatch = [regex]::Match($clockText,'\A([1-9][0-9]{0,18}) ([1-9][0-9]{0,18})\r?\n\z')
    $clockValid = $clockMatch.Success -and [long]$clockMatch.Groups[1].Value -eq $clock.pid -and
        $clock.exit_code -eq 0 -and $clock.stderr.Length -eq 0 -and -not $clock.failure
    if ($clockMatch.Success -and [long]$clockMatch.Groups[1].Value -ne $clock.pid) {
        Wait-SubNativeUnresolved $clock 'clock_image_has_an_unobserved_original_child'
    }
    Close-SubOriginalPython $clock
    if (-not $clockValid) { throw 'Pinned Python3.13 original clock probe failed.' }
    [long]$nativeEnd = [long]$clockMatch.Groups[2].Value + [long](Get-SubNativeRemaining $ending) * 1000000
    $input = [ordered]@{schema='snake.native-scope.command/1';
        executable=[ordered]@{path=$toolPin.path;sha256=$toolPin.sha256};
        python=[ordered]@{path=$pythonPin.path;sha256=$pythonPin.sha256};
        args=@($Arguments);cwd=[IO.Path]::GetFullPath($Cwd);environment=@{};timeout_ms=$TimeoutMs;
        original_end_monotonic_ns=$nativeEnd;stdout=(Join-Path $directory 'target.stdout');
        stderr=(Join-Path $directory 'target.stderr');receipt=(Join-Path $directory 'result.json')}
    $inputPath=Join-Path $directory 'input.json'
    $inputBytes=[Text.UTF8Encoding]::new($false).GetBytes(($input | ConvertTo-Json -Depth 6 -Compress))
    if ($inputBytes.Length -gt 65536) { throw 'Native input byte bound.' }
    Write-SubNativeExclusive $inputPath $inputBytes
    $inputPin=Get-SubNativePin $inputPath 65536
    $original=Invoke-SubOriginalPython $pythonPin @('-I','-S','-B',$shellPin.path,$ownerPin.path,$ownerPin.sha256,$inputPath,$inputPin.sha256) $Cwd $ending (Join-Path $directory 'helper')
    try {
        foreach ($pin in @($pythonPin,$ownerPin,$shellPin,$toolPin,$inputPin)) { Assert-SubNativePin $pin }
        $lines=@([Text.Encoding]::ASCII.GetString($original.stdout) -split '\r?\n' | Where-Object { $_.StartsWith('SUB_NATIVE_SCOPE ') })
        if ($lines.Count -ne 1 -or $original.exit_code -ne 0 -or $original.stderr.Length -ne 0) { throw 'Original native shell commitment missing.' }
        $pattern='\ASUB_NATIVE_SCOPE 1 ([1-9][0-9]{0,18}) ([1-9][0-9]{0,18}) ([0-9a-f]{64}) ([0-9a-f]{64}) ([0-9a-f]{64}) (exited|failed) (-?[0-9]{1,11}) ([01]) ([01]) ([0-9a-f]{64}) ([0-9]{1,8}) ([0-9a-f]{64}) ([0-9]{1,8})\z'
        $match=[regex]::Match($lines[0],$pattern)
        if (-not $match.Success -or [long]$match.Groups[1].Value -ne $original.pid -or
            [long]$match.Groups[2].Value -ne $nativeEnd -or $match.Groups[3].Value -cne $inputPin.sha256) { throw 'Original native shell identity differs.' }
        $resultPin=Get-SubNativePin $input.receipt 262144
        $ownedPin=Get-SubNativePin ($input.receipt + '.ownership.json') 262144
        if ($resultPin.sha256 -cne $match.Groups[4].Value -or $ownedPin.sha256 -cne $match.Groups[5].Value) { throw 'Original nested receipt changed.' }
        $state=$match.Groups[6].Value
        $exitCode=[long]$match.Groups[7].Value
        $withinEnd=$match.Groups[9].Value -ceq '1'
        if ($state -ceq 'exited') {
            $stdout=Get-SubNativePin $input.stdout 8388608
            $stderr=Get-SubNativePin $input.stderr 8388608
            if ($stdout.sha256 -cne $match.Groups[10].Value -or $stdout.bytes -ne [long]$match.Groups[11].Value -or
                $stderr.sha256 -cne $match.Groups[12].Value -or $stderr.bytes -ne [long]$match.Groups[13].Value) { throw 'Original bounded output changed.' }
        }
        $joined=[ordered]@{schema='sub.native-powershell-scope/1'; original_pid=$original.pid;
            original_ending_ticks=$ending; original_native_end_monotonic_ns=$nativeEnd;
            python=$pythonPin; owner=$ownerPin; shell=$shellPin; target=$toolPin; input=$inputPin;
            result=$resultPin; ownership=$ownedPin; commitment=$lines[0];
            original_root_exit=$original.root_exit; original_stdout_eof=$original.streams.stdout.eof;
            original_stderr_eof=$original.streams.stderr.eof; logical_failure=$original.failure}
        Write-SubNativeExclusive (Join-Path $directory 'joined.json') ([Text.UTF8Encoding]::new($false).GetBytes(($joined | ConvertTo-Json -Depth 6 -Compress)))
    } catch {
        Wait-SubNativeUnresolved $original ('nested_scope_unverified:' + $_.Exception.GetType().Name)
    }
    # Original root, readers and nested scope are now independently joined.
    Close-SubOriginalPython $original
    $stdoutText = if ($state -ceq 'exited') { [Text.Encoding]::UTF8.GetString((Read-SubNativeBytes $stdout 8388608)) } else { '' }
    $stderrText = if ($state -ceq 'exited') { [Text.Encoding]::UTF8.GetString((Read-SubNativeBytes $stderr 8388608)) } else { '' }
    if ((Get-SubNativeRemaining $ending) -le 0) { Set-SubNativeLogicalFailure $original 'original_deadline' }
    if ($original.failure -or -not $withinEnd -or $state -cne 'exited' -or
        ($exitCode -eq 0 -and $match.Groups[8].Value -cne '1')) { throw 'Original native logical command failed.' }
    return [pscustomobject]@{exit_code=$exitCode; stdout=$stdoutText; stderr=$stderrText;
        receipt=(Join-Path $directory 'joined.json')}
}
