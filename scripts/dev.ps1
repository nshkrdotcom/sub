# Opt-in, process-scoped Windows development signing. No system policy changes.
[CmdletBinding()]
param([string]$Thumbprint, [Parameter(Mandatory)][Alias('Run')][scriptblock]$SubDevCommand)
$ErrorActionPreference = 'Stop'
function Invoke-SubDevNative([string]$Executable,[string[]]$Arguments) {
    $output = & $Executable @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Development command failed ($LASTEXITCODE)" }
    return ($output -join [Environment]::NewLine).TrimEnd()
}
$subDevRoot = Split-Path -Parent $PSScriptRoot
$subDevNative = Join-Path $subDevRoot 'native'
$subDevSign = Join-Path $PSScriptRoot 'sign.ps1'
$subDevSource = Join-Path $PSScriptRoot 'rustc-sign-wrapper.rs'
$subDevRustup = (Get-Command rustup.exe -CommandType Application -ErrorAction Stop).Source
$subDevChannel = (Get-Content -LiteralPath (Join-Path $subDevNative 'rust-toolchain') -Raw).Trim()
if ($subDevChannel -notmatch '^\d+\.\d+\.\d+$') { throw 'Invalid native Rust pin.' }
$subDevArchitecture = [Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString()
$subDevTargetTriple = switch ($subDevArchitecture) {
    'X64' { 'x86_64-pc-windows-msvc' }
    'Arm64' { 'aarch64-pc-windows-msvc' }
    default { throw "Unsupported native Windows architecture: $subDevArchitecture" }
}
$subDevToolchain = "$subDevChannel-$subDevTargetTriple"
$subDevNames = @('SUB_DEV_SIGNING','SUB_DEV_SIGN_THUMBPRINT','SUB_DEV_SIGN_SCRIPT','RUSTC_WRAPPER',
    'CARGO_TARGET_DIR','CARGO_BUILD_TARGET_DIR','CARGO_BUILD_BUILD_DIR','RUSTUP_AUTO_INSTALL','PSModulePath')
$subDevPrior = @{}
foreach ($subDevName in $subDevNames) { $subDevPrior[$subDevName] = [Environment]::GetEnvironmentVariable($subDevName, 'Process') }
try {
    foreach ($subDevName in @('RUSTC_WRAPPER','RUSTC_WORKSPACE_WRAPPER','CARGO_BUILD_RUSTC_WRAPPER',
        'CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER','CARGO_TARGET_DIR','CARGO_BUILD_TARGET_DIR','CARGO_BUILD_BUILD_DIR')) {
        if ([Environment]::GetEnvironmentVariable($subDevName, 'Process')) {
            throw "Conflicting $subDevName; enter signed development from an ordinary shell."
        }
    }
    $env:RUSTUP_AUTO_INSTALL = '0'
    $subDevThumb = & $subDevSign -CheckCertificate -Thumbprint $Thumbprint
    if ($subDevThumb -isnot [string] -or $subDevThumb -cnotmatch '^[0-9A-F]{40}$') { throw 'Invalid certificate check response.' }
    $subDevHost = Invoke-SubDevNative $subDevRustup @('run',$subDevToolchain,'rustc','--print','host-tuple')
    if ($subDevHost -cne $subDevTargetTriple) { throw 'Unexpected Rust compiler host.' }
    $subDevCompiler = Invoke-SubDevNative $subDevRustup @('which','--toolchain',$subDevToolchain,'rustc')
    $subDevHashes = @($subDevRoot, $subDevThumb, $subDevToolchain)
    foreach ($subDevFile in @($subDevCompiler, $subDevSource, $subDevSign, $PSCommandPath)) { $subDevHashes += (Get-FileHash -LiteralPath $subDevFile -Algorithm SHA256).Hash }
    $subDevSha = [Security.Cryptography.SHA256]::Create()
    try { $subDevKey = [BitConverter]::ToString($subDevSha.ComputeHash([Text.Encoding]::UTF8.GetBytes(($subDevHashes -join "`n")))).Replace('-','').ToLowerInvariant() }
    finally { $subDevSha.Dispose() }
    $subDevCacheRoot = if ($env:SUB_DEV_CACHE_ROOT) { [IO.Path]::GetFullPath($env:SUB_DEV_CACHE_ROOT) } else { Join-Path $env:LOCALAPPDATA 'Sub\dev-signed' }
    $subDevTarget = Join-Path $subDevCacheRoot $subDevKey.Substring(0,32)
    New-Item -ItemType Directory -Path $subDevTarget -Force | Out-Null
    $subDevWrapper = Join-Path $subDevTarget 'rustc-sign-wrapper.exe'
    $subDevCached = Test-Path -LiteralPath $subDevWrapper -PathType Leaf
    if ($subDevCached) {
        try { & $subDevSign -Path $subDevWrapper -Thumbprint $subDevThumb -VerifyOnly }
        catch {
            Write-Host '[sub development signing] Rebuilding invalid cached compiler wrapper.'
            Remove-Item -LiteralPath $subDevWrapper -Force
            $subDevCached = $false
        }
    }
    if (-not $subDevCached) {
        $subDevTemp = Join-Path $subDevTarget ('wrapper-' + [Guid]::NewGuid().ToString('N') + '.exe')
        try {
            $null = Invoke-SubDevNative $subDevRustup @('run',$subDevToolchain,'rustc','--edition=2024','-D','warnings',$subDevSource,'-o',$subDevTemp)
            & $subDevSign -Path $subDevTemp -Thumbprint $subDevThumb
            Move-Item -LiteralPath $subDevTemp -Destination $subDevWrapper
            & $subDevSign -Path $subDevWrapper -Thumbprint $subDevThumb -VerifyOnly
        }
        finally { if (Test-Path -LiteralPath $subDevTemp) { Remove-Item -LiteralPath $subDevTemp -Force } }
    }
    $env:SUB_DEV_SIGN_THUMBPRINT = $subDevThumb
    $env:SUB_DEV_SIGN_SCRIPT = $subDevSign
    $env:RUSTC_WRAPPER = $subDevWrapper
    $env:CARGO_TARGET_DIR = $subDevTarget
    $env:CARGO_BUILD_TARGET_DIR = $subDevTarget
    $env:CARGO_BUILD_BUILD_DIR = $subDevTarget
    $env:SUB_DEV_SIGNING = 'required'
    Write-Host "[sub development signing] Signed native cache: $subDevTarget"
    # Cargo and Mix start Windows PowerShell indirectly. Let it resolve its
    # own inbox modules instead of loading the parent pwsh edition's modules.
    if ($PSVersionTable.PSEdition -eq 'Core') { $env:PSModulePath = $null }
    & $SubDevCommand
}
finally {
    foreach ($subDevName in $subDevNames) { [Environment]::SetEnvironmentVariable($subDevName, $subDevPrior[$subDevName], 'Process') }
}
