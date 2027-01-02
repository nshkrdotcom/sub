[CmdletBinding()]
param([Parameter(Mandatory)][string]$Root)
$ErrorActionPreference = 'Stop'
if (-not [IO.Path]::IsPathRooted($Root)) { throw 'Installation root must be absolute.' }
$subStoreRoot = [IO.Path]::GetFullPath($Root)
$subStoreUser = [Security.Principal.WindowsIdentity]::GetCurrent().User
$subStoreSystem = [Security.Principal.SecurityIdentifier]::new('S-1-5-18')
if (-not (Test-Path -LiteralPath $subStoreRoot)) {
    $subStoreAcl = [Security.AccessControl.DirectorySecurity]::new()
    $subStoreAcl.SetOwner($subStoreUser)
    $subStoreAcl.SetAccessRuleProtection($true, $false)
    foreach ($subStoreSid in @($subStoreUser, $subStoreSystem)) {
        $subStoreRule = [Security.AccessControl.FileSystemAccessRule]::new($subStoreSid,
            [Security.AccessControl.FileSystemRights]::FullControl,
            [Security.AccessControl.InheritanceFlags]'ContainerInherit,ObjectInherit',
            [Security.AccessControl.PropagationFlags]::None,
            [Security.AccessControl.AccessControlType]::Allow)
        $null = $subStoreAcl.AddAccessRule($subStoreRule)
    }
    $subStoreParent = [IO.Path]::GetDirectoryName($subStoreRoot)
    [IO.Directory]::CreateDirectory($subStoreParent) | Out-Null
    [IO.Directory]::CreateDirectory($subStoreRoot, $subStoreAcl) | Out-Null
}
$subStoreItem = Get-Item -LiteralPath $subStoreRoot -Force
if (-not $subStoreItem.PSIsContainer -or ($subStoreItem.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
    throw 'Installation root is not a plain directory.'
}
$subStoreCursor = $subStoreItem
while ($subStoreCursor) {
    if ($subStoreCursor.Attributes -band [IO.FileAttributes]::ReparsePoint) { throw 'Installation path contains a reparse point.' }
    $subStoreCursor = $subStoreCursor.Parent
}
# Use the same .NET ACL API as creation. A pwsh parent can export modules
# that the inbox Windows PowerShell process cannot load.
$subStoreObserved = $subStoreItem.GetAccessControl()
if ($subStoreObserved.GetOwner([Security.Principal.SecurityIdentifier]) -ne $subStoreUser -or
    -not $subStoreObserved.AreAccessRulesProtected) { throw 'Installation owner or inheritance mismatch.' }
$subStoreRules = @($subStoreObserved.GetAccessRules($true, $true, [Security.Principal.SecurityIdentifier]))
if ($subStoreRules.Count -ne 2) { throw 'Unexpected installation access rule.' }
foreach ($subStoreRule in $subStoreRules) {
    if ($subStoreRule.IdentityReference -notin @($subStoreUser, $subStoreSystem) -or
        $subStoreRule.AccessControlType -ne 'Allow' -or
        $subStoreRule.FileSystemRights -ne [Security.AccessControl.FileSystemRights]::FullControl) {
        throw 'Installation access rule mismatch.'
    }
}
Write-Output 'verified'
