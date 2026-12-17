# Run inside scripts/dev.ps1. Checks only locally produced development bytes.
[CmdletBinding()]
param([ValidateSet('BeforeBuild','AfterBuild')][string]$Phase = 'BeforeBuild')
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$sign = Join-Path $repo 'scripts\sign.ps1'
$native = Join-Path $repo 'native'
$target = 'x86_64-pc-windows-msvc'
$toolchain = ([regex]::Match((Get-Content -LiteralPath (Join-Path $native 'rust-toolchain.toml') -Raw), '(?m)^channel\s*=\s*"([^"]+)"').Groups[1].Value) + '-' + $target
$rustup = (Get-Command rustup.exe -CommandType Application -ErrorAction Stop).Source
if ($env:SUB_DEV_SIGNING -ne 'required' -or -not $env:CARGO_TARGET_DIR -or -not $env:RUSTC_WRAPPER) {
    throw 'Run signing qualification inside the signed development session.'
}
$release = Join-Path $env:CARGO_TARGET_DIR "$target\release"
$guardian = Join-Path $release 'subd.exe'
$fixture = Join-Path $release 'sub-fixture.exe'

function Assert-Rejected([string]$Label, [scriptblock]$Operation) {
    $rejected = $false
    try { & $Operation }
    catch { $rejected = $true; Write-Host "[signing check] $Label rejected: $($_.Exception.Message)" }
    if (-not $rejected) { throw "Expected rejection: $Label" }
}
function Hash([string]$File) { (Get-FileHash -LiteralPath $File -Algorithm SHA256).Hash }
function Invoke-Checked([string]$Label, [string]$Exe, [string[]]$Arguments) {
    # Windows PowerShell 5.1 can promote redirected compiler stderr to an
    # error record even on success. Preserve diagnostics; judge the exit code.
    $old = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { & $Exe @Arguments; $code = $LASTEXITCODE }
    finally { $ErrorActionPreference = $old }
    if ($code -ne 0) { throw "$Label exited $code." }
}
# Match the installer's exact content-addressed identity, including the
# underscore in x86_64. Validate before joining the name to a filesystem path.
function Assert-InstalledIdentity($Manifest, $Expected, [string]$Label) {
    if ($Manifest.provenance -cne 'source-development-signed') {
        throw "Missing signed-development native provenance at $Label (observed: $($Manifest.provenance))."
    }
    if ($Manifest.target -cne $target -or $Manifest.protocol_major -ne 1) {
        throw "Unexpected native target or protocol at $Label."
    }
    if ($Manifest.package_version -cne $Expected.package_version) {
        throw "Unexpected native package version at $Label."
    }
    if ($Manifest.sha256 -cne $Expected.sha256 -or $Manifest.size -ne $Expected.size) {
        throw "Installed manifest does not identify the signed Cargo artifact at $Label."
    }
    $expectedName = "subd-$($Expected.package_version)-${target}-$($Expected.sha256).exe"
    if ($Manifest.name -cne $expectedName) {
        throw "Invalid content-addressed native filename at $Label (expected: $expectedName)."
    }
}
function Test-InstalledIdentity {
    $digest = 'a' * 64
    $valid = @{
        provenance = 'source-development-signed'; target = $target; protocol_major = 1
        package_version = '0.1.0'; sha256 = $digest; size = 1234
        name = "subd-0.1.0-${target}-${digest}.exe"
    }
    $expected = @{ package_version = '0.1.0'; sha256 = $digest; size = 1234 }
    Assert-InstalledIdentity $valid $expected 'identity regression'
    $invalid = @{
        provenance = 'source'; target = 'x86_64-unknown-linux-gnu'; protocol_major = 2
        package_version = '0.2.0'; sha256 = ('b' * 64); size = 1235
        name = ('..\' + $valid.name)
    }
    foreach ($field in $invalid.Keys) {
        $bad = $valid.Clone()
        $bad[$field] = $invalid[$field]
        Assert-Rejected "installed manifest $field mismatch" {
            Assert-InstalledIdentity $bad $expected 'identity regression'
        }
    }
    Write-Host '[signing check] Content-addressed Windows identity accepted; all mismatched identities rejected.'
}
function Verify-Installed([string]$Priv, $Expected) {
    $manifestPath = Join-Path $Priv 'installed-native.json'
    if (-not (Test-Path -LiteralPath $manifestPath -PathType Leaf)) {
        throw "Installed native manifest not found: $manifestPath"
    }
    $manifest = Get-Content -LiteralPath $manifestPath -Raw | ConvertFrom-Json
    Assert-InstalledIdentity $manifest $Expected $Priv
    $path = Join-Path (Join-Path $Priv 'native') $manifest.name
    & $sign -Path $path -VerifyOnly
    if ((Hash $path).ToLowerInvariant() -cne $Expected.sha256 -or (Get-Item -LiteralPath $path).Length -ne $Expected.size) {
        throw "Installed guardian bytes differ from the signed native build: $Priv"
    }
    Write-Host "[signing check] Verified installed guardian provenance, signature, size and SHA-256 at $Priv ($($Expected.sha256))"
}

if ($Phase -eq 'AfterBuild') {
    # Enumeration is verification only. Never sign arbitrary cached files.
    $files = @(Get-ChildItem -LiteralPath $env:CARGO_TARGET_DIR -File -Recurse | Where-Object { $_.Extension -in @('.exe','.dll') })
    if (-not @($files | Where-Object { $_.Extension -eq '.dll' -and $_.Name -like 'serde_derive*' }).Count -or
        -not @($files | Where-Object { $_.Name -like 'build-script-*exe' }).Count) {
        throw 'Expected Cargo procedural macro and build-script artifacts were not found.'
    }
    & $sign -Path @($files | ForEach-Object FullName) -VerifyOnly
    Write-Host "[signing check] Verified $($files.Count) cached PE artifacts, including build scripts, proc macros and test binaries."
    $versionProof = Invoke-Checked 'Signed Cargo guardian version' $guardian @('version')
    if ($versionProof -isnot [string] -or $versionProof -cnotmatch '^subd ([0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?) protocol 1\.0$') {
        throw 'Unexpected signed Cargo guardian version response.'
    }
    $expected = @{
        package_version = $Matches[1]
        sha256 = (Hash $guardian).ToLowerInvariant()
        size = (Get-Item -LiteralPath $guardian).Length
    }
    $testPriv = Join-Path $repo 'apps\sub\_build\test\lib\sub\priv'
    Verify-Installed $testPriv $expected
    $copiedFixture = Join-Path $testPriv 'test-fixtures\sub-fixture.exe'
    & $sign -Path $copiedFixture -VerifyOnly
    if ((Hash $copiedFixture) -ne (Hash $fixture)) { throw 'Installed test fixture differs from signed build.' }
    Verify-Installed (Join-Path $repo 'apps\sub\_build\dev\lib\sub\priv') $expected
    Verify-Installed (Join-Path $repo 'integration\port_only\_build\test\lib\sub\priv') $expected
    Verify-Installed (Join-Path $repo 'integration\port_only\_build\prod\lib\sub\priv') $expected
    $releaseLib = Join-Path $repo 'integration\port_only\_build\prod\rel\sub_port_consumer\lib'
    $subLib = @(Get-ChildItem -LiteralPath $releaseLib -Directory -Filter 'sub-*')
    if ($subLib.Count -ne 1) { throw 'Cannot identify installed Sub library in consumer release.' }
    Verify-Installed (Join-Path $subLib[0].FullName 'priv') $expected
    return
}

Test-InstalledIdentity
& $sign -CheckCertificate | Out-Null
& $sign -Path $env:RUSTC_WRAPPER -VerifyOnly
Assert-Rejected 'malformed certificate identity' { & $sign -CheckCertificate -Thumbprint 'bad' }
$missing = '0' * 40
if (Test-Path -LiteralPath "Cert:\CurrentUser\My\$missing") { $missing = '1' * 40 }
Assert-Rejected 'missing certificate' { & $sign -CheckCertificate -Thumbprint $missing }
$scratch = Join-Path $env:CARGO_TARGET_DIR ('qualification-' + [Guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $scratch | Out-Null
try {
    $source = Join-Path $scratch 'probe.rs'
    [IO.File]::WriteAllText($source, 'fn main() { println!("sub signed development probe"); }')
    $unsigned = Join-Path $scratch 'unsigned.exe'
    Invoke-Checked 'Unsigned probe compilation' $rustup @('run',$toolchain,'rustc','--edition=2024','-D','warnings',$source,'-o',$unsigned)
    Assert-Rejected 'unsigned probe' { & $sign -Path $unsigned -VerifyOnly }
    $signed = Join-Path $scratch ('signed probe ' + [char]0x03BB + '.exe')
    Copy-Item -LiteralPath $unsigned -Destination $signed
    & $sign -Path $signed
    $digest = Hash $signed
    & $sign -Path $signed
    if ((Hash $signed) -ne $digest) { throw 'Repeated signing changed valid signed bytes.' }
    & $sign -Path $signed -VerifyOnly
    $proof = Invoke-Checked 'Signed probe' $signed @()
    if ($proof -ne 'sub signed development probe') { throw 'Signed probe returned unexpected output.' }
    # The first byte of the .text section is inside the Authenticode digest.
    # Never execute this tampered copy.
    $tampered = Join-Path $scratch 'tampered.exe'
    $bytes = [IO.File]::ReadAllBytes($signed)
    $pe = [BitConverter]::ToInt32($bytes, 0x3c)
    $count = [BitConverter]::ToUInt16($bytes, $pe + 6)
    $section = $pe + 24 + [BitConverter]::ToUInt16($bytes, $pe + 20)
    $changed = $false
    for ($i = 0; $i -lt $count; $i++) {
        $offset = $section + 40 * $i
        $name = [Text.Encoding]::ASCII.GetString($bytes, $offset, 8).TrimEnd([char]0)
        if ($name -eq '.text' -and [BitConverter]::ToUInt32($bytes, $offset + 16) -gt 0) {
            $raw = [BitConverter]::ToUInt32($bytes, $offset + 20)
            $bytes[$raw] = $bytes[$raw] -bxor 1
            $changed = $true
            break
        }
    }
    if (-not $changed) { throw 'Could not identify an Authenticode-covered PE section.' }
    [IO.File]::WriteAllBytes($tampered, $bytes)
    Assert-Rejected 'tampered signature' { & $sign -Path $tampered -VerifyOnly }
    Assert-Rejected 'attempt to re-sign tampered bytes' { & $sign -Path $tampered }
    $vendor = Join-Path $env:SystemRoot 'System32\WindowsPowerShell\v1.0\powershell.exe'
    $vendorHash = Hash $vendor
    Assert-Rejected 'vendor signature as personal signer' { & $sign -Path $vendor -VerifyOnly }
    if ((Hash $vendor) -ne $vendorHash) { throw 'Vendor binary changed.' }

    $wrapperTest = Join-Path $scratch 'wrapper-tests.exe'
    Invoke-Checked 'Compiler wrapper unit test compilation' $rustup @('run',$toolchain,'rustc','--edition=2024','--test','-D','warnings',(Join-Path $repo 'scripts\rustc-sign-wrapper.rs'),'-o',$wrapperTest)
    & $sign -Path $wrapperTest
    Invoke-Checked 'Compiler wrapper unit tests' $wrapperTest @()
    $rustc = Invoke-Checked 'Resolve pinned rustc' $rustup @('which','--toolchain',$toolchain,'rustc')
    $wrapped = Join-Path $scratch 'wrapped.exe'
    Invoke-Checked 'Wrapped PE compilation' $env:RUSTC_WRAPPER @($rustc,'--edition=2024','--crate-type=bin','--emit=link','--error-format=json','--json=artifacts',$source,'-o',$wrapped)
    & $sign -Path $wrapped -VerifyOnly
    Invoke-Checked 'Wrapped signed probe execution' $wrapped @()
    $priorThumb = $env:SUB_DEV_SIGN_THUMBPRINT
    $priorError = $ErrorActionPreference
    try {
        $env:SUB_DEV_SIGN_THUMBPRINT = 'invalid'
        $ErrorActionPreference = 'Continue'
        $refused = Join-Path $scratch 'refused.exe'
        & $env:RUSTC_WRAPPER $rustc --edition=2024 --crate-type=bin --emit=link --error-format=json --json=artifacts $source -o $refused
        $code = $LASTEXITCODE
        if ($code -eq 0 -or -not (Test-Path -LiteralPath $refused -PathType Leaf)) { throw 'Expected completed link followed by signing failure.' }
    }
    finally { $env:SUB_DEV_SIGN_THUMBPRINT = $priorThumb; $ErrorActionPreference = $priorError }
    Assert-Rejected 'compiler artifact left unsigned after failed signing' { & $sign -Path $refused -VerifyOnly }
    $invalidSource = Join-Path $scratch 'invalid.rs'
    [IO.File]::WriteAllText($invalidSource, 'fn main() { not_valid_rust }')
    try {
        $ErrorActionPreference = 'Continue'
        & $env:RUSTC_WRAPPER $rustc --edition=2024 --crate-type=bin --emit=link --error-format=json --json=artifacts $invalidSource -o (Join-Path $scratch 'invalid.exe')
        if ($LASTEXITCODE -eq 0) { throw 'Compiler wrapper hid a real compiler failure.' }
    } finally { $ErrorActionPreference = $priorError }
    # Neither rejected artifact is executed or put into Cargo's cache.
} finally { Remove-Item -LiteralPath $scratch -Recurse -Force }

Push-Location $native
try {
    $kind = if (Test-Path -LiteralPath $guardian -PathType Leaf) { 'existing cache' } else { 'first release build in selected cache' }
    Write-Host "[signing check] Cargo release build ($kind); first signed compilation can take several minutes."
    $sw = [Diagnostics.Stopwatch]::StartNew()
    Invoke-Checked 'Signed Cargo build' $rustup @('run',$toolchain,'cargo','build','--release','--locked','--target',$target,'-p','subd','-p','sub-fixture')
    Write-Host "[signing check] Release build elapsed_ms=$($sw.ElapsedMilliseconds)"
    & $sign -Path @($guardian, $fixture) -VerifyOnly
    $guardianHash = Hash $guardian
    $fixtureHash = Hash $fixture
    $sw.Restart()
    Invoke-Checked 'Warm signed Cargo build' $rustup @('run',$toolchain,'cargo','build','--release','--locked','--target',$target,'-p','subd','-p','sub-fixture')
    if ((Hash $guardian) -ne $guardianHash -or (Hash $fixture) -ne $fixtureHash) { throw 'Warm build changed signed artifacts.' }
    Write-Host "[signing check] Warm build preserved both hashes; elapsed_ms=$($sw.ElapsedMilliseconds)"
} finally { Pop-Location }
