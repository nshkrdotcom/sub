# Production signing only. Development trust exceptions are deliberately absent.
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string[]]$Path,
    [Parameter(Mandatory)][ValidateSet('x86_64-pc-windows-msvc','aarch64-pc-windows-msvc')][string]$Target,
    [Parameter(Mandatory)][string]$SignTool,
    [Parameter(Mandatory)][string]$Thumbprint,
    [Parameter(Mandatory)][string]$PolicyId,
    [ValidateSet('CurrentUser','LocalMachine')][string]$StoreLocation = 'CurrentUser',
    [string]$StoreName = 'My',
    [string]$TimestampUrl,
    [switch]$VerifyOnly,
    [string]$Receipt,
    [Parameter(Mandatory)][string]$NativePython,
    [Parameter(Mandatory)][string]$NativePythonSha256,
    [Parameter(Mandatory)][string]$NativeScopeSha256,
    [Parameter(Mandatory)][string]$NativeScopeShellSha256,
    [Parameter(Mandatory)][string]$NativeScopePowerShellSha256,
    [Parameter(Mandatory)][string]$NativeEvidence
)
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
$subReleaseScopeScript = Join-Path $PSScriptRoot 'native-scope.ps1'
if ($NativeScopePowerShellSha256 -cnotmatch '^[0-9a-f]{64}$' -or
    (Get-FileHash -LiteralPath $subReleaseScopeScript -Algorithm SHA256).Hash.ToLowerInvariant() -cne $NativeScopePowerShellSha256) {
    throw 'Pinned PowerShell native owner source differs.'
}
. $subReleaseScopeScript
$subReleaseScopeOwner = Join-Path (Split-Path -Parent $PSScriptRoot) 'build_support\native_scope.py'
$subReleaseScopeShell = Join-Path (Split-Path -Parent $PSScriptRoot) 'build_support\native_scope_shell.py'

function Assert-SubRegularPath([string]$Candidate, [bool]$AllowNewLeaf = $false) {
    # Inspect the supplied path before Resolve-Path can conceal an ancestor
    # junction. Release tools and artifacts belong to the local installation.
    if ($Candidate -cnotmatch '^[A-Za-z]:[\\/]' -or
        @($Candidate.Substring(3).Split([char[]]'\\/') | Where-Object { $_ -eq '.' -or $_ -eq '..' }).Count -ne 0) {
        throw 'A normalized local absolute release path is required.'
    }
    $subPathFull = [IO.Path]::GetFullPath($Candidate)
    if ($subPathFull.Substring(3).Contains(':')) { throw 'Alternate data stream release paths are forbidden.' }
    $subPathCursor = $subPathFull
    $subPathLeaf = $true
    while ($subPathCursor) {
        if ($subPathLeaf -and $AllowNewLeaf -and -not (Test-Path -LiteralPath $subPathCursor)) {
            # Only the final receipt name may be new; every parent is checked.
        } else {
            $subPathItem = Get-Item -LiteralPath $subPathCursor -Force -ErrorAction Stop
            if (($subPathItem.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0 -or
                ($subPathLeaf -and $subPathItem.PSIsContainer) -or
                (-not $subPathLeaf -and -not $subPathItem.PSIsContainer)) {
                throw 'Release path contains a reparse point or unexpected file type.'
            }
        }
        $subPathParent = [IO.Path]::GetDirectoryName($subPathCursor.TrimEnd([char[]]'\\/'))
        if (-not $subPathParent) { break }
        $subPathCursor = $subPathParent
        $subPathLeaf = $false
    }
    return $subPathFull
}

if ($Path.Count -lt 1 -or $Path.Count -gt 32) { throw 'Expected one through 32 artifacts.' }
if ($Thumbprint -cnotmatch '^[0-9A-F]{40}$' -or $PolicyId -cnotmatch '^[A-Za-z0-9][A-Za-z0-9_.+-]{0,63}$') {
    throw 'Invalid signing policy identity.'
}
if (-not [IO.Path]::IsPathRooted($SignTool) -or -not (Test-Path -LiteralPath $SignTool -PathType Leaf)) {
    throw 'An explicit installed SignTool path is required.'
}
$SignTool = Assert-SubRegularPath $SignTool
$subReleaseToolHash = (Get-FileHash -LiteralPath $SignTool -Algorithm SHA256).Hash
$subReleaseScriptPath = Assert-SubRegularPath $PSCommandPath
$subReleaseScriptHash = (Get-FileHash -LiteralPath $subReleaseScriptPath -Algorithm SHA256).Hash

function Invoke-SubSignTool([string[]]$Arguments) {
    [void](Assert-SubRegularPath $SignTool)
    if ((Get-FileHash -LiteralPath $SignTool -Algorithm SHA256).Hash -cne $subReleaseToolHash) {
        throw 'Pinned SignTool bytes changed before invocation.'
    }
    $subToolRun = Invoke-SubNativeScope -Executable $SignTool -Arguments $Arguments -Cwd $PSScriptRoot `
        -Python $NativePython -PythonSha256 $NativePythonSha256 -Owner $subReleaseScopeOwner `
        -OwnerSha256 $NativeScopeSha256 -Shell $subReleaseScopeShell -ShellSha256 $NativeScopeShellSha256 `
        -Evidence $NativeEvidence
    if ($subToolRun.stdout) { Write-Host $subToolRun.stdout }
    if ($subToolRun.stderr) { Write-Host $subToolRun.stderr }
    $subToolExit = $subToolRun.exit_code
    [void](Assert-SubRegularPath $SignTool)
    if ((Get-FileHash -LiteralPath $SignTool -Algorithm SHA256).Hash -cne $subReleaseToolHash) {
        throw 'Pinned SignTool bytes changed during invocation.'
    }
    if ($subToolExit -ne 0) { throw "SignTool failed with exit code $subToolExit." }
}
if (-not $VerifyOnly) {
    $subReleaseTimestamp = $null
    if (-not [Uri]::TryCreate($TimestampUrl, [UriKind]::Absolute, [ref]$subReleaseTimestamp) -or
        $subReleaseTimestamp.Scheme -ne 'https') { throw 'An HTTPS RFC3161 timestamp service is required.' }
    if ($StoreName -cnotmatch '^[A-Za-z0-9_-]{1,64}$') { throw 'Invalid certificate store name.' }
    $subReleaseCertificate = Get-Item -LiteralPath "Cert:\$StoreLocation\$StoreName\$Thumbprint" -ErrorAction Stop
    $subReleaseNow = Get-Date
    if (-not $subReleaseCertificate.HasPrivateKey -or $subReleaseCertificate.NotBefore -gt $subReleaseNow -or
        $subReleaseCertificate.NotAfter -le $subReleaseNow -or
        -not @($subReleaseCertificate.EnhancedKeyUsageList | Where-Object { $_.ObjectId -eq '1.3.6.1.5.5.7.3.3' }).Count) {
        throw 'Configured production certificate is not currently authorized for code signing.'
    }
}

# The finite structural inspector supplements the platform trust decision. SignTool
# remains responsible for Authenticode file binding, chains and timestamp trust;
# SignedCms verifies each decoded signature and enumerates every publisher.
if (-not ('System.Security.Cryptography.Pkcs.SignedCms' -as [type])) {
    Add-Type -AssemblyName System.Security
}
if (-not ('System.Security.Cryptography.Pkcs.SignedCms' -as [type])) {
    Add-Type -AssemblyName System.Security.Cryptography.Pkcs
}

function Get-SubDerRecord([byte[]]$Bytes, [bool]$AllowPadding) {
    if ($Bytes.Length -lt 2 -or $Bytes.Length -gt 4194304 -or $Bytes[0] -ne 0x30) {
        throw 'Certificate record is not bounded DER SignedData.'
    }
    [long]$subDerLength = $Bytes[1]
    [int]$subDerHeader = 2
    if ($subDerLength -ge 128) {
        [int]$subDerOctets = $subDerLength -band 127
        if ($subDerOctets -lt 1 -or $subDerOctets -gt 4 -or $Bytes.Length -lt (2 + $subDerOctets) -or
            $Bytes[2] -eq 0) { throw 'Invalid DER certificate length.' }
        $subDerLength = 0
        for ($subDerIndex = 0; $subDerIndex -lt $subDerOctets; $subDerIndex++) {
            $subDerLength = ($subDerLength * 256) + $Bytes[2 + $subDerIndex]
        }
        if ($subDerLength -lt 128) { throw 'Nonminimal DER certificate length.' }
        $subDerHeader += $subDerOctets
    }
    [long]$subDerEnd = $subDerHeader + $subDerLength
    [long]$subDerPadding = $Bytes.Length - $subDerEnd
    if ($subDerLength -lt 1 -or $subDerPadding -lt 0 -or $subDerPadding -gt 7 -or
        (-not $AllowPadding -and $subDerPadding -ne 0)) { throw 'Truncated or trailing certificate data.' }
    for ([long]$subDerIndex = $subDerEnd; $subDerIndex -lt $Bytes.Length; $subDerIndex++) {
        if ($Bytes[$subDerIndex] -ne 0) { throw 'Nonzero certificate alignment padding.' }
    }
    $subDerResult = [byte[]]::new([int]$subDerEnd)
    [Array]::Copy($Bytes, 0, $subDerResult, 0, $subDerResult.Length)
    return ,$subDerResult
}

function Get-SubPECertificates([string]$File) {
    $subPeStream = [IO.File]::Open($File, [IO.FileMode]::Open, [IO.FileAccess]::Read, [IO.FileShare]::Read)
    $subPeReader = [IO.BinaryReader]::new($subPeStream)
    $subPeRecords = [Collections.Generic.List[byte[]]]::new()
    try {
        if ($subPeStream.Length -lt 64 -or $subPeStream.Length -gt 1073741824 -or
            $subPeReader.ReadUInt16() -ne 0x5a4d) { throw 'Invalid or oversized PE DOS header.' }
        $subPeStream.Position = 0x3c
        [long]$subPeOffset = $subPeReader.ReadUInt32()
        if ($subPeOffset -lt 64 -or $subPeOffset -gt $subPeStream.Length - 24) { throw 'Invalid PE offset.' }
        $subPeStream.Position = $subPeOffset
        if ($subPeReader.ReadUInt32() -ne 0x4550) { throw 'Invalid PE signature.' }
        $subPeMachine = $subPeReader.ReadUInt16()
        $subPeExpected = if ($Target -eq 'aarch64-pc-windows-msvc') { 0xaa64 } else { 0x8664 }
        if ($subPeMachine -ne $subPeExpected) { throw 'PE target does not match the selected native target.' }
        $subPeStream.Position = $subPeOffset + 20
        $subPeOptionalSize = $subPeReader.ReadUInt16()
        [long]$subPeOptional = $subPeOffset + 24
        $subPeStream.Position = $subPeOptional
        if ($subPeReader.ReadUInt16() -ne 0x20b -or $subPeOptionalSize -lt 152 -or
            $subPeOptional + $subPeOptionalSize -gt $subPeStream.Length) { throw 'Invalid PE32+ header.' }
        $subPeStream.Position = $subPeOptional + 108
        if ($subPeReader.ReadUInt32() -lt 5) { throw 'PE has no security directory.' }
        $subPeStream.Position = $subPeOptional + 144
        [long]$subPeTable = $subPeReader.ReadUInt32()
        [long]$subPeSize = $subPeReader.ReadUInt32()
        if ($subPeTable -eq 0 -and $subPeSize -eq 0) { return ,$subPeRecords }
        if ($subPeTable -lt ($subPeOptional + $subPeOptionalSize) -or ($subPeTable % 8) -ne 0 -or
            $subPeSize -lt 8 -or $subPeSize -gt 4194304 -or ($subPeSize % 8) -ne 0 -or
            $subPeTable -gt ($subPeStream.Length - $subPeSize)) { throw 'Invalid PE certificate table bounds.' }
        [long]$subPeEnd = $subPeTable + $subPeSize
        [long]$subPePosition = $subPeTable
        while ($subPePosition -lt $subPeEnd) {
            if ($subPeRecords.Count -ge 32 -or $subPeEnd - $subPePosition -lt 8) {
                throw 'PE certificate table count or framing exceeded.'
            }
            $subPeStream.Position = $subPePosition
            [long]$subPeLength = $subPeReader.ReadUInt32()
            $subPeRevision = $subPeReader.ReadUInt16()
            $subPeType = $subPeReader.ReadUInt16()
            if ($subPeLength -lt 10 -or $subPeLength -gt ($subPeEnd - $subPePosition) -or
                $subPeRevision -ne 0x0200 -or $subPeType -ne 0x0002) {
                throw 'Unsupported or malformed WIN_CERTIFICATE entry.'
            }
            [long]$subPeRounded = ($subPeLength + 7) -band (-bnot [long]7)
            if ($subPeRounded -gt ($subPeEnd - $subPePosition)) { throw 'Truncated WIN_CERTIFICATE alignment.' }
            $subPeRecord = $subPeReader.ReadBytes([int]($subPeLength - 8))
            if ($subPeRecord.Length -ne ($subPeLength - 8)) { throw 'Truncated certificate record.' }
            $subPeRecords.Add((Get-SubDerRecord $subPeRecord $true))
            for ($subPePadding = $subPeLength; $subPePadding -lt $subPeRounded; $subPePadding++) {
                if ($subPeReader.ReadByte() -ne 0) { throw 'Nonzero WIN_CERTIFICATE alignment padding.' }
            }
            $subPePosition += $subPeRounded
        }
        if ($subPePosition -ne $subPeEnd) { throw 'Certificate table size mismatch.' }
        return ,$subPeRecords
    } finally { $subPeReader.Dispose(); $subPeStream.Dispose() }
}

function Assert-SubTimestampSigner($Signer, $Certificates, $Budget) {
    $Budget.Timestamps++
    if ($Budget.Timestamps -gt 128 -or -not $Signer.Certificate) { throw 'Timestamp signer count or certificate invalid.' }
    $Signer.CheckSignature($Certificates, $true)
    $subTimestampEku = @($Signer.Certificate.Extensions | Where-Object {
        $_.Oid.Value -eq '2.5.29.37'
    })
    if ($subTimestampEku.Count -ne 1 -or -not @($subTimestampEku[0].EnhancedKeyUsages | Where-Object {
        $_.Value -eq '1.3.6.1.5.5.7.3.8'
    }).Count) { throw 'Timestamp signer lacks the timestamping EKU.' }
}

function Assert-SubEmbeddedCms([byte[]]$Bytes, [int]$Depth, $Budget) {
    $Budget.Cms++
    $Budget.Bytes += $Bytes.Length
    if ($Depth -gt 8 -or $Budget.Cms -gt 128 -or $Budget.Bytes -gt 16777216) {
        throw 'Embedded signature nesting or cumulative bytes exceeded.'
    }
    $subCms = [Security.Cryptography.Pkcs.SignedCms]::new()
    $subCms.Decode((Get-SubDerRecord $Bytes $false))
    if ($subCms.Detached -or $subCms.ContentInfo.ContentType.Value -ne '1.3.6.1.4.1.311.2.1.4' -or
        $subCms.SignerInfos.Count -lt 1 -or $subCms.SignerInfos.Count -gt 32 -or
        $subCms.Certificates.Count -gt 256) { throw 'Invalid Authenticode SignedData.' }
    foreach ($subSigner in $subCms.SignerInfos) {
        $Budget.Signers++
        if ($Budget.Signers -gt 128 -or -not $subSigner.Certificate -or
            $subSigner.Certificate.Thumbprint -cne $Thumbprint) { throw 'An embedded signature has an unauthorized publisher.' }
        $subSigner.CheckSignature($subCms.Certificates, $true)
        [bool]$subHasTimestamp = $false
        if ($subSigner.CounterSignerInfos.Count -gt 16 -or $subSigner.UnsignedAttributes.Count -gt 128) {
            throw 'Embedded signature metadata count exceeded.'
        }
        foreach ($subCounterSigner in $subSigner.CounterSignerInfos) {
            Assert-SubTimestampSigner $subCounterSigner $subCms.Certificates $Budget
            $subHasTimestamp = $true
        }
        foreach ($subAttribute in $subSigner.UnsignedAttributes) {
            $Budget.Attributes += $subAttribute.Values.Count
            if ($subAttribute.Values.Count -lt 1 -or $subAttribute.Values.Count -gt 128 -or
                $Budget.Attributes -gt 4096) { throw 'Signature attribute cumulative count exceeded.' }
            if ($subAttribute.Oid.Value -eq '1.3.6.1.4.1.311.2.4.1') {
                foreach ($subNested in $subAttribute.Values) {
                    Assert-SubEmbeddedCms $subNested.RawData ($Depth + 1) $Budget
                }
            } elseif ($subAttribute.Oid.Value -eq '1.3.6.1.4.1.311.3.3.1') {
                foreach ($subTimestampValue in $subAttribute.Values) {
                    $Budget.Bytes += $subTimestampValue.RawData.Length
                    if ($Budget.Bytes -gt 16777216) { throw 'Timestamp cumulative bytes exceeded.' }
                    $subTimestamp = [Security.Cryptography.Pkcs.SignedCms]::new()
                    $subTimestamp.Decode((Get-SubDerRecord $subTimestampValue.RawData $false))
                    if ($subTimestamp.Detached -or
                        $subTimestamp.ContentInfo.ContentType.Value -ne '1.2.840.113549.1.9.16.1.4' -or
                        $subTimestamp.SignerInfos.Count -lt 1 -or $subTimestamp.SignerInfos.Count -gt 16 -or
                        $subTimestamp.Certificates.Count -gt 256) { throw 'Malformed RFC3161 timestamp token.' }
                    foreach ($subTimestampSigner in $subTimestamp.SignerInfos) {
                        Assert-SubTimestampSigner $subTimestampSigner $subTimestamp.Certificates $Budget
                    }
                    # SignTool /all /tw verifies this token's binding to its
                    # owning signature and its platform timestamp chain policy.
                    $subHasTimestamp = $true
                }
            }
        }
        if (-not $subHasTimestamp) { throw 'An embedded signature has no verified timestamp.' }
    }
}

function Assert-SubReleaseSignature([string]$File) {
    Invoke-SubSignTool -Arguments @('verify','/pa','/all','/tw','/v',$File)
    $subReleaseRecords = Get-SubPECertificates $File
    if ($subReleaseRecords.Count -lt 1) { throw 'No embedded Authenticode signature.' }
    $subReleaseBudget = [pscustomobject]@{ Cms=0; Bytes=0L; Signers=0; Timestamps=0; Attributes=0 }
    foreach ($subReleaseRecord in $subReleaseRecords) {
        Assert-SubEmbeddedCms $subReleaseRecord 0 $subReleaseBudget
    }
    $subReleaseSignature = Get-AuthenticodeSignature -LiteralPath $File
    if ($subReleaseSignature.Status -ne 'Valid' -or $subReleaseSignature.SignatureType -ne 'Authenticode' -or
        -not $subReleaseSignature.SignerCertificate -or -not $subReleaseSignature.TimeStamperCertificate -or
        $subReleaseSignature.SignerCertificate.Thumbprint -cne $Thumbprint) {
        throw 'Production publisher, chain or timestamp verification failed.'
    }
    return $subReleaseBudget.Signers
}

$subReleaseItems = @()
$subReleaseSeen = [Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)
foreach ($subReleaseInput in $Path) {
    $subReleaseFile = Assert-SubRegularPath $subReleaseInput
    if (-not $subReleaseSeen.Add($subReleaseFile)) { throw 'Duplicate production artifact.' }
    $subReleaseItem = Get-Item -LiteralPath $subReleaseFile -Force
    if ($subReleaseItem.PSIsContainer -or ($subReleaseItem.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
        throw 'Production artifact must be a regular file.'
    }
    $subReleaseEmbedded = (Get-SubPECertificates $subReleaseFile).Count -gt 0
    if (-not $VerifyOnly -and -not $subReleaseEmbedded) {
        $subReleaseArgs = @('sign','/fd','SHA256','/sha1',$Thumbprint,'/s',$StoreName,
            '/tr',$TimestampUrl,'/td','SHA256','/v')
        if ($StoreLocation -eq 'LocalMachine') { $subReleaseArgs += '/sm' }
        $subReleaseArgs += $subReleaseFile
        Invoke-SubSignTool -Arguments $subReleaseArgs
    }
    # Existing signatures are never silently replaced or treated as unsigned.
    $subReleaseSignerCount = Assert-SubReleaseSignature $subReleaseFile
    [void](Assert-SubRegularPath $subReleaseFile)
    $subReleaseFinal = Get-Item -LiteralPath $subReleaseFile -Force
    $subReleaseHash = (Get-FileHash -LiteralPath $subReleaseFile -Algorithm SHA256).Hash.ToLowerInvariant()
    $subReleaseItems += [ordered]@{ path=$subReleaseFile; size=$subReleaseFinal.Length; sha256=$subReleaseHash; embedded_signatures=$subReleaseSignerCount }
}
$subReleaseResult = [ordered]@{
    schema='sub.signature-receipt/1'; target=$Target; policy_id=$PolicyId; trust='release';
    publisher_thumbprint=$Thumbprint; timestamp_required=$true; artifacts=$subReleaseItems
}
$subReleaseJson = $subReleaseResult | ConvertTo-Json -Depth 5 -Compress
if ($Receipt) {
    $Receipt = Assert-SubRegularPath $Receipt $true
    $subReleaseEncoding = [Text.UTF8Encoding]::new($false)
    $subReleaseStream = [IO.File]::Open($Receipt, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write, [IO.FileShare]::None)
    try {
        $subReleaseEncoded = $subReleaseEncoding.GetBytes($subReleaseJson)
        $subReleaseStream.Write($subReleaseEncoded, 0, $subReleaseEncoded.Length)
        $subReleaseStream.Flush($true)
    } finally { $subReleaseStream.Dispose() }
}
[void](Assert-SubRegularPath $subReleaseScriptPath)
if ((Get-FileHash -LiteralPath $subReleaseScriptPath -Algorithm SHA256).Hash -cne $subReleaseScriptHash) {
    throw 'Release verifier bytes changed during invocation.'
}
if ((Get-FileHash -LiteralPath $subReleaseScopeScript -Algorithm SHA256).Hash.ToLowerInvariant() -cne $NativeScopePowerShellSha256) {
    throw 'PowerShell native owner source changed during signing.'
}
Write-Output $subReleaseJson
