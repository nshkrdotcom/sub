# Actual native-Windows release policy witnesses. This producer never creates a
# credential and never installs a trust root. The two supplied code-signing
# certificates and timestamp service must already satisfy the host's policy.
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Inputs,
    [Parameter(Mandatory)][string]$Output
)
$ErrorActionPreference = 'Stop'
$subFixtureInputItem = Get-Item -LiteralPath $Inputs -Force -ErrorAction Stop
if ($subFixtureInputItem.PSIsContainer -or $subFixtureInputItem.Length -gt 65536 -or
    ($subFixtureInputItem.Attributes -band [IO.FileAttributes]::ReparsePoint)) { throw 'Invalid fixture input file.' }
$subFixtureInput = Get-Content -LiteralPath $Inputs -Raw | ConvertFrom-Json
if ($subFixtureInput.schema -cne 'sub.signature-fixtures/1' -or
    (@($subFixtureInput.targets.PSObject.Properties.Name | Sort-Object) -join ',') -cne
        'aarch64-pc-windows-msvc,x86_64-pc-windows-msvc') { throw 'Invalid signature fixture inputs.' }
if (-not [IO.Path]::IsPathRooted($Output) -or (Test-Path -LiteralPath $Output)) {
    throw 'Fixture output must be a fresh absolute directory.'
}
New-Item -ItemType Directory -Path $Output -ErrorAction Stop | Out-Null
$subFixturePins = @{}
foreach ($subFixtureTool in @('release_script','signtool','powershell')) {
    $subFixtureFile = $subFixtureInput.$subFixtureTool
    if (-not [IO.Path]::IsPathRooted($subFixtureFile.path) -or
        $subFixtureFile.sha256 -cnotmatch '^[0-9a-f]{64}$' -or
        (Get-FileHash -LiteralPath $subFixtureFile.path -Algorithm SHA256).Hash.ToLowerInvariant() -cne $subFixtureFile.sha256) {
        throw "Invalid pinned fixture tool: $subFixtureTool."
    }
    $subFixturePins[$subFixtureTool] = $subFixtureFile
}
foreach ($subFixtureThumb in @($subFixtureInput.publisher_a, $subFixtureInput.publisher_b)) {
    if ($subFixtureThumb -cnotmatch '^[0-9A-F]{40}$') { throw 'Explicit fixture publisher thumbprints are required.' }
}
if ($subFixtureInput.publisher_a -ceq $subFixtureInput.publisher_b) { throw 'Two distinct fixture publishers are required.' }
if ($subFixtureInput.timestamp_url -notmatch '^https://') { throw 'An actual trusted HTTPS timestamp service is required.' }
if ($subFixtureInput.store_location -cnotin @('CurrentUser','LocalMachine') -or
    $subFixtureInput.store_name -cnotmatch '^[A-Za-z0-9_-]{1,64}$') { throw 'Invalid fixture signing store.' }

Add-Type -TypeDefinition @'
using System;
using System.IO;
using System.Text;
using System.Threading.Tasks;
public static class SubSignatureCapture {
    public static async Task<string> Read(StreamReader reader) {
        var chars = new char[4096];
        var output = new StringBuilder();
        bool overflow = false;
        int count;
        while ((count = await reader.ReadAsync(chars, 0, chars.Length)) > 0) {
            if (output.Length + count <= 1048576) output.Append(chars, 0, count);
            else overflow = true;
        }
        if (overflow) throw new IOException("Fixture command diagnostic bound exceeded.");
        return output.ToString();
    }
}
'@

function Quote-SubFixtureArgument([string]$Value) {
    if ($Value.Contains([char]0)) { throw 'NUL in command argument.' }
    return '"' + [regex]::Replace([regex]::Replace($Value, '(\\*)"', '$1$1\"'), '(\\+)$', '$1$1') + '"'
}

$subFixtureCommands = [Collections.Generic.List[object]]::new()
$subFixtureUnresolved = [Collections.Generic.List[object]]::new()
$subFixturePendingOwners = [Collections.Generic.List[object]]::new()
function Invoke-SubFixtureCommand([string]$Tool, [string[]]$Arguments) {
    $subFixturePin = $subFixturePins[$Tool]
    foreach ($subFixturePinnedTool in $subFixturePins.Keys) {
        $subFixtureCheck = $subFixturePins[$subFixturePinnedTool]
        if ((Get-FileHash -LiteralPath $subFixtureCheck.path -Algorithm SHA256).Hash.ToLowerInvariant() -cne $subFixtureCheck.sha256) {
            throw "Fixture tool changed before invocation: $subFixturePinnedTool."
        }
    }
    $subFixtureStart = [Diagnostics.ProcessStartInfo]::new()
    $subFixtureStart.FileName = $subFixturePin.path
    $subFixtureStart.Arguments = (@($Arguments | ForEach-Object { Quote-SubFixtureArgument $_ }) -join ' ')
    $subFixtureStart.UseShellExecute = $false
    $subFixtureStart.RedirectStandardOutput = $true
    $subFixtureStart.RedirectStandardError = $true
    $subFixtureStart.CreateNoWindow = $true
    $subFixtureProcess = [Diagnostics.Process]::new()
    $subFixtureProcess.StartInfo = $subFixtureStart
    if (-not $subFixtureProcess.Start()) { throw 'Fixture command failed to start.' }
    $subFixtureStdout = [SubSignatureCapture]::Read($subFixtureProcess.StandardOutput)
    $subFixtureStderr = [SubSignatureCapture]::Read($subFixtureProcess.StandardError)
    if (-not $subFixtureProcess.WaitForExit(60000)) {
        $subFixtureUnresolved.Add([ordered]@{pid=$subFixtureProcess.Id; process_start_utc_ticks=$subFixtureProcess.StartTime.ToUniversalTime().Ticks;
            tool=$Tool; executable=$subFixturePin.path; executable_sha256=$subFixturePin.sha256; argv=$Arguments;
            state='unresolved'; reason='original_deadline'})
        $subFixturePendingOwners.Add([pscustomobject]@{process=$subFixtureProcess; stdout=$subFixtureStdout; stderr=$subFixtureStderr})
        # Preserve the real process and its diagnostics owner. Timeout is not
        # proof of cessation and no retry may sign this artifact.
        throw 'Fixture command remains unresolved after its original deadline.'
    }
    $subFixtureCode = $subFixtureProcess.ExitCode
    $subFixtureOut = $subFixtureStdout.GetAwaiter().GetResult()
    $subFixtureErr = $subFixtureStderr.GetAwaiter().GetResult()
    $subFixtureProcess.Dispose()
    foreach ($subFixturePinnedTool in $subFixturePins.Keys) {
        $subFixtureCheck = $subFixturePins[$subFixturePinnedTool]
        if ((Get-FileHash -LiteralPath $subFixtureCheck.path -Algorithm SHA256).Hash.ToLowerInvariant() -cne $subFixtureCheck.sha256) {
            throw "Fixture tool changed during invocation: $subFixturePinnedTool."
        }
    }
    $subFixtureCommands.Add([ordered]@{tool=$Tool; argv=$Arguments; exit_code=$subFixtureCode; stdout=$subFixtureOut; stderr=$subFixtureErr})
    return [pscustomobject]@{ exit_code=$subFixtureCode; stdout=$subFixtureOut; stderr=$subFixtureErr }
}

function Set-SubFixtureSignature([string]$File, [string]$Publisher, [bool]$Append, [bool]$Timestamp) {
    $subFixtureArgs = @('sign','/fd','SHA256','/sha1',$Publisher,'/s',$subFixtureInput.store_name)
    if ($subFixtureInput.store_location -ceq 'LocalMachine') { $subFixtureArgs += '/sm' }
    if ($Append) { $subFixtureArgs += '/as' }
    if ($Timestamp) { $subFixtureArgs += @('/tr',$subFixtureInput.timestamp_url,'/td','SHA256') }
    $subFixtureArgs += $File
    $subFixtureRun = Invoke-SubFixtureCommand -Tool 'signtool' -Arguments $subFixtureArgs
    if ($subFixtureRun.exit_code -ne 0) { throw 'Actual fixture signing failed.' }
}

function Assert-SubFixtureNativeTrust([string]$File) {
    # This independent native precondition distinguishes our publisher and
    # per-signature timestamp refusals from an unrelated untrusted-chain cut.
    $subFixtureTrust = Invoke-SubFixtureCommand -Tool 'signtool' -Arguments @('verify','/pa','/all','/v',$File)
    if ($subFixtureTrust.exit_code -ne 0) { throw 'Fixture prerequisite failed: all embedded native chains must be trusted.' }
}

function Get-SubFixtureCertificateTable([byte[]]$Bytes) {
    if ($Bytes.Length -lt 64) { throw 'Fixture PE is truncated.' }
    $subFixturePe = [BitConverter]::ToUInt32($Bytes, 0x3c)
    $subFixtureSecurity = $subFixturePe + 24 + 144
    if ($subFixtureSecurity + 8 -gt $Bytes.Length) { throw 'Fixture PE security directory is truncated.' }
    return [pscustomobject]@{directory=$subFixtureSecurity; offset=[BitConverter]::ToUInt32($Bytes,$subFixtureSecurity);
        size=[BitConverter]::ToUInt32($Bytes,$subFixtureSecurity+4)}
}

function Add-SubFixtureTopLevelCertificate([string]$File) {
    $subFixtureBytes = [IO.File]::ReadAllBytes($File)
    $subFixtureTable = Get-SubFixtureCertificateTable $subFixtureBytes
    if ($subFixtureTable.size -lt 8 -or $subFixtureTable.size -gt 4194304 -or
        $subFixtureTable.offset + $subFixtureTable.size -ne $subFixtureBytes.Length) {
        throw 'Top-level witness requires the actual certificate table at EOF.'
    }
    $subFixtureJoined = [byte[]]::new($subFixtureBytes.Length + $subFixtureTable.size)
    [Array]::Copy($subFixtureBytes, 0, $subFixtureJoined, 0, $subFixtureBytes.Length)
    [Array]::Copy($subFixtureBytes, $subFixtureTable.offset, $subFixtureJoined, $subFixtureBytes.Length, $subFixtureTable.size)
    [Array]::Copy([BitConverter]::GetBytes([uint32]($subFixtureTable.size * 2)), 0, $subFixtureJoined, $subFixtureTable.directory+4, 4)
    [IO.File]::WriteAllBytes($File, $subFixtureJoined)
}

function Invoke-SubFixtureVerification([string]$File, [string]$Target, [bool]$VerifyOnly = $true) {
    $subFixtureArgs = @('-NoProfile','-NonInteractive','-ExecutionPolicy','Bypass','-File',
        $subFixturePins.release_script.path,'-Path',$File,'-Target',$Target,'-SignTool',$subFixturePins.signtool.path,
        '-Thumbprint',$subFixtureInput.publisher_a,'-PolicyId','fixture-release','-StoreLocation',$subFixtureInput.store_location,
        '-StoreName',$subFixtureInput.store_name,'-TimestampUrl',$subFixtureInput.timestamp_url)
    if ($VerifyOnly) { $subFixtureArgs += '-VerifyOnly' }
    return Invoke-SubFixtureCommand -Tool 'powershell' -Arguments $subFixtureArgs
}

$subFixtureAssertions = [Collections.Generic.List[object]]::new()
function Assert-SubFixture([string]$Case, [string]$Target, [string]$File, [bool]$Expected, [int]$Signers = 0, [bool]$VerifyOnly = $true) {
    $subFixtureBefore = (Get-FileHash -LiteralPath $File -Algorithm SHA256).Hash
    $subFixtureObserved = Invoke-SubFixtureVerification $File $Target $VerifyOnly
    $subFixtureAfter = (Get-FileHash -LiteralPath $File -Algorithm SHA256).Hash
    $subFixturePassed = (($subFixtureObserved.exit_code -eq 0) -eq $Expected) -and $subFixtureBefore -ceq $subFixtureAfter
    if ($Expected -and $subFixtureObserved.exit_code -eq 0) {
        $subFixtureJson = @($subFixtureObserved.stdout -split "`r?`n" | Where-Object { $_.StartsWith('{') })[-1] | ConvertFrom-Json
        $subFixturePassed = $subFixturePassed -and $subFixtureJson.schema -ceq 'sub.signature-receipt/1' -and
            @($subFixtureJson.artifacts).Count -eq 1 -and $subFixtureJson.artifacts[0].embedded_signatures -eq $Signers -and
            $subFixtureJson.artifacts[0].sha256 -ceq $subFixtureAfter.ToLowerInvariant()
    }
    $subFixtureAssertions.Add([ordered]@{case_id=$Case; target=$Target; state=$(if($subFixturePassed){'executed_passed'}else{'executed_failed'});
        expected_accept=$Expected; observed_exit=$subFixtureObserved.exit_code; unchanged=($subFixtureBefore -ceq $subFixtureAfter);
        artifact=$File; sha256=$subFixtureAfter.ToLowerInvariant()})
}

try {
    foreach ($subFixtureTarget in @('x86_64-pc-windows-msvc','aarch64-pc-windows-msvc')) {
        $subFixtureSource = $subFixtureInput.targets.$subFixtureTarget
        if ($subFixtureSource.sha256 -cnotmatch '^[0-9a-f]{64}$' -or
            (Get-FileHash -LiteralPath $subFixtureSource.path -Algorithm SHA256).Hash.ToLowerInvariant() -cne $subFixtureSource.sha256) {
            throw 'Unsigned target fixture does not match its source pin.'
        }
        $subFixtureSourceBytes = [IO.File]::ReadAllBytes($subFixtureSource.path)
        if ((Get-SubFixtureCertificateTable $subFixtureSourceBytes).size -ne 0) { throw 'Fixture source must be unsigned.' }
        $subFixtureTargetDir = Join-Path $Output $subFixtureTarget
        New-Item -ItemType Directory -Path $subFixtureTargetDir | Out-Null
        foreach ($subFixtureName in @('single','nested','top-level','wrong-publisher','missing-timestamp','drift')) {
            $subFixtureFile = Join-Path $subFixtureTargetDir ($subFixtureName + '.exe')
            Copy-Item -LiteralPath $subFixtureSource.path -Destination $subFixtureFile
            Set-SubFixtureSignature $subFixtureFile $subFixtureInput.publisher_a $false $true
            switch ($subFixtureName) {
                'single' { Assert-SubFixture 'single-authorized' $subFixtureTarget $subFixtureFile $true 1 }
                'nested' {
                    Set-SubFixtureSignature $subFixtureFile $subFixtureInput.publisher_a $true $true
                    Assert-SubFixture 'nested-authorized' $subFixtureTarget $subFixtureFile $true 2
                }
                'top-level' {
                    Add-SubFixtureTopLevelCertificate $subFixtureFile
                    Assert-SubFixture 'top-level-authorized' $subFixtureTarget $subFixtureFile $true 2
                }
                'wrong-publisher' {
                    Set-SubFixtureSignature $subFixtureFile $subFixtureInput.publisher_b $true $true
                    Assert-SubFixtureNativeTrust $subFixtureFile
                    Assert-SubFixture 'nested-wrong-publisher' $subFixtureTarget $subFixtureFile $false
                    Assert-SubFixture 'failed-existing-signature-preserved' $subFixtureTarget $subFixtureFile $false 0 $false
                }
                'missing-timestamp' {
                    Set-SubFixtureSignature $subFixtureFile $subFixtureInput.publisher_a $true $false
                    Assert-SubFixtureNativeTrust $subFixtureFile
                    Assert-SubFixture 'nested-missing-timestamp' $subFixtureTarget $subFixtureFile $false
                }
                'drift' {
                    $subFixtureDrift = [IO.File]::ReadAllBytes($subFixtureFile)
                    # DOS-stub text lies in Authenticode's hashed image bytes;
                    # it is outside the PE header and certificate exclusions.
                    $subFixtureDrift[0x40] = $subFixtureDrift[0x40] -bxor 1
                    [IO.File]::WriteAllBytes($subFixtureFile, $subFixtureDrift)
                    Assert-SubFixture 'post-sign-byte-drift' $subFixtureTarget $subFixtureFile $false
                }
            }
        }
        $subFixtureOpposite = if ($subFixtureTarget -ceq 'x86_64-pc-windows-msvc') {'aarch64-pc-windows-msvc'} else {'x86_64-pc-windows-msvc'}
        Assert-SubFixture 'wrong-pe-machine' $subFixtureOpposite (Join-Path $subFixtureTargetDir 'single.exe') $false
        $subFixtureJunction = Join-Path $Output ($subFixtureTarget + '-junction')
        New-Item -ItemType Junction -Path $subFixtureJunction -Target $subFixtureTargetDir | Out-Null
        try { Assert-SubFixture 'ancestor-junction' $subFixtureTarget (Join-Path $subFixtureJunction 'single.exe') $false }
        finally { [IO.Directory]::Delete($subFixtureJunction) }
    }
} finally {
    $subFixtureResult = [ordered]@{schema='sub.signature-fixture-results/1'; input_sha256=(Get-FileHash -LiteralPath $Inputs -Algorithm SHA256).Hash.ToLowerInvariant();
        tools=$subFixturePins; assertions=$subFixtureAssertions; commands=$subFixtureCommands; unresolved=$subFixtureUnresolved}
    [IO.File]::WriteAllText((Join-Path $Output 'results.json'), ($subFixtureResult | ConvertTo-Json -Depth 12), [Text.UTF8Encoding]::new($false))
}
if ($subFixtureUnresolved.Count -ne 0 -or @($subFixtureAssertions | Where-Object { $_.state -cne 'executed_passed' }).Count -ne 0 -or
    $subFixtureAssertions.Count -ne 18) { throw 'Native signature fixture gate failed.' }
