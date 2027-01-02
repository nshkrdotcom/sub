# Local development only. This is not the public release signing gate.
[CmdletBinding(DefaultParameterSetName='Files')]
param(
    [Parameter(Mandatory, ParameterSetName='Files')][string[]]$Path,
    [Parameter(Mandatory, ParameterSetName='Certificate')][switch]$CheckCertificate,
    [Parameter(Mandatory, ParameterSetName='Compiler')][string]$ArtifactList,
    [Parameter(ParameterSetName='Compiler')][switch]$RequireLinkedPE,
    [Parameter(ParameterSetName='Files')][switch]$VerifyOnly,
    [string]$Thumbprint,
    [string]$Configuration = (Join-Path $env:USERPROFILE '.config\sub\development-signing.json')
)
$ErrorActionPreference = 'Stop'

if (-not $Thumbprint) { $Thumbprint = $env:SUB_DEV_SIGN_THUMBPRINT }
if (-not $Thumbprint -and (Test-Path -LiteralPath $Configuration -PathType Leaf)) {
    $Thumbprint = [string](Get-Content -LiteralPath $Configuration -Raw | ConvertFrom-Json).certificate_thumbprint
}
if (-not $Thumbprint) {
    throw "Configure SUB_DEV_SIGN_THUMBPRINT or $Configuration before entering signed development."
}
$Thumbprint = $Thumbprint.Replace(' ', '').ToUpperInvariant()
if ($Thumbprint -cnotmatch '^[0-9A-F]{40}$') { throw 'Invalid development certificate thumbprint.' }
$cert = Get-Item -LiteralPath "Cert:\CurrentUser\My\$Thumbprint" -ErrorAction Stop
$now = Get-Date
if ($cert.NotBefore -gt $now -or $cert.NotAfter -le $now) {
    throw 'Development signing certificate is outside its validity period.'
}
if (-not $VerifyOnly -and -not $cert.HasPrivateKey) { throw 'Development signing certificate has no private key.' }
if (-not @($cert.EnhancedKeyUsageList | Where-Object { $_.ObjectId -eq '1.3.6.1.5.5.7.3.3' }).Count) {
    throw 'Development signing certificate lacks the Code Signing EKU.'
}
if ($CheckCertificate) { Write-Output $Thumbprint; return }

function Assert-LocalSignature($Signature, [string]$FilePath) {
    if (-not $Signature.SignerCertificate -or $Signature.SignatureType -ne 'Authenticode') {
        throw "No embedded Authenticode signature on $FilePath."
    }
    if ($Signature.SignerCertificate.Thumbprint -ne $Thumbprint) {
        throw "Unexpected signer on $FilePath. Existing signatures are never replaced."
    }
    if ($Signature.Status -eq 'Valid') { return 'valid' }
    # A personal App Control-authorized certificate need not be in Trusted Root.
    # This narrow English status-message exception is development-only.
    if ($Signature.Status -eq 'UnknownError' -and
        $Signature.StatusMessage -like '*terminated in a root certificate which is not trusted by the trust provider*') {
        return 'development untrusted root'
    }
    throw "Signature verification failed on $FilePath ($($Signature.Status): $($Signature.StatusMessage))."
}


# Do not bless a damaged embedded signature that Windows reports as NotSigned.
# Check the PE security directory before allowing a first-time signature.
function Assert-UnsignedPE([string]$FilePath) {
    $stream = [IO.File]::OpenRead($FilePath)
    $reader = [IO.BinaryReader]::new($stream)
    try {
        if ($stream.Length -lt 64 -or $reader.ReadUInt16() -ne 0x5a4d) { throw 'Invalid DOS header.' }
        $stream.Position = 0x3c
        $pe = $reader.ReadUInt32()
        if ($pe -gt ($stream.Length - 24)) { throw 'Invalid PE header offset.' }
        $stream.Position = $pe
        if ($reader.ReadUInt32() -ne 0x00004550) { throw 'Invalid PE signature.' }
        $stream.Position = $pe + 20
        $optionalSize = $reader.ReadUInt16()
        $optional = $pe + 24
        $stream.Position = $optional
        $magic = $reader.ReadUInt16()
        $directory = if ($magic -eq 0x20b) { 112 } elseif ($magic -eq 0x10b) { 96 } else { throw 'Invalid PE optional header.' }
        if ($optionalSize -lt ($directory + 40) -or ($optional + $optionalSize) -gt $stream.Length) { throw 'Missing PE security directory.' }
        $stream.Position = $optional + $directory - 4
        if ($reader.ReadUInt32() -lt 5) { throw 'Missing PE data directories.' }
        $stream.Position = $optional + $directory + 32
        $offset = $reader.ReadUInt32()
        $size = $reader.ReadUInt32()
        if ($offset -ne 0 -or $size -ne 0) { throw 'Existing PE certificate table must not be re-signed.' }
    } finally { $reader.Dispose(); $stream.Dispose() }
}

if ($ArtifactList) {
    if ($env:SUB_DEV_SIGNING -ne 'required' -or -not $env:CARGO_TARGET_DIR) {
        throw 'Compiler artifact signing requires the signed development environment.'
    }
    $root = (Resolve-Path -LiteralPath $env:CARGO_TARGET_DIR).ProviderPath.TrimEnd([char[]]@('\','/'))
    $prefix = $root + [IO.Path]::DirectorySeparatorChar
    $paths = [Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)
    foreach ($line in Get-Content -LiteralPath $ArtifactList -Encoding UTF8) {
        $record = ConvertFrom-Json -InputObject $line -ErrorAction Stop
        if ($record.'$message_type' -cne 'artifact' -or $record.artifact -isnot [string] -or
            -not $record.artifact -or $record.emit -isnot [string] -or -not $record.emit) {
            throw 'Malformed compiler artifact notification.'
        }
        if ($record.emit -cne 'link' -or [IO.Path]::GetExtension($record.artifact) -notin @('.exe','.dll')) { continue }
        $resolved = (Resolve-Path -LiteralPath $record.artifact -ErrorAction Stop).ProviderPath
        if (-not $resolved.StartsWith($prefix, [StringComparison]::OrdinalIgnoreCase)) {
            throw "Compiler emitted a PE outside its signed build directory: $resolved"
        }
        # Do not follow a substituted file or subdirectory outside this cache.
        $candidate = $resolved
        while (-not [string]::Equals($candidate, $root, [StringComparison]::OrdinalIgnoreCase)) {
            if ((Get-Item -LiteralPath $candidate -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) {
                throw "Compiler artifact has a reparse-point component: $candidate"
            }
            $candidate = [IO.Path]::GetDirectoryName($candidate)
        }
        $null = $paths.Add($resolved)
    }
    if ($RequireLinkedPE -and $paths.Count -eq 0) { throw 'Compiler emitted no required linked PE notification.' }
    $Path = @($paths)
}

foreach ($item in $Path) {
    $resolved = (Resolve-Path -LiteralPath $item).ProviderPath
    if (-not (Test-Path -LiteralPath $resolved -PathType Leaf) -or
        [IO.Path]::GetExtension($resolved) -notin @('.exe','.dll')) { throw "Not a PE artifact: $resolved" }
    $signature = Get-AuthenticodeSignature -LiteralPath $resolved
    if (-not $VerifyOnly -and $signature.Status -eq 'NotSigned' -and
        $signature.SignatureType -eq 'None' -and -not $signature.SignerCertificate) {
        Assert-UnsignedPE $resolved
        $null = Set-AuthenticodeSignature -LiteralPath $resolved -Certificate $cert -HashAlgorithm SHA256
        $signature = Get-AuthenticodeSignature -LiteralPath $resolved
        $message = 'Signed and verified'
    } else {
        $message = 'Verified'
    }
    $trust = Assert-LocalSignature $signature $resolved
    if (-not $ArtifactList) { Write-Host "[sub development signing] $message $resolved ($trust)" }
}
