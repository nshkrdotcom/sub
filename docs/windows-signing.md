# Windows native development signing

Sub supports two independent signing lifecycles. **Local development signing
is optional and never qualifies a binary for public distribution.** Ordinary
Windows developers whose policy permits their own locally compiled programs
can use the normal Cargo and Mix commands. Linux requires no signing setup.
Precompiled package consumers do not use these development tools.

## Choose the local workflow

- On a workstation that permits ordinary local executables, use the
  development instructions in the repository README without any signing
  configuration.
- If an existing App Control for Business (WDAC) policy authorizes your
  development certificate, enter the signed development environment below.
  An explicit thumbprint selects a certificate; Sub never changes the policy.
- Smart App Control, SmartScreen, enterprise App Control, and PowerShell
  script restrictions are separate mechanisms. A personal Authenticode
  signature may not satisfy every policy, especially reputation-based Smart
  App Control. Do not disable security controls or add broad exclusions to
  build Sub. If a policy blocks the toolchain or the signed output, use the
  diagnostics below and consult the machine administrator or use a suitable
  development/CI host. WSL can test the Linux target, not the Windows target.

## Configure a certificate once

Use an existing code-signing certificate in `Cert:\CurrentUser\My`, with its
private key available to your development account. An administrator or your
organization may already have supplied one. No elevation, private-key export,
root-certificate import, new certificate purchase, or policy change is part of
Sub's workflow. Use a certificate that your local policy actually authorizes.

Choose either a process-scoped environment variable:

```powershell
$env:SUB_DEV_SIGN_THUMBPRINT = 'YOUR_40_HEX_CHARACTER_THUMBPRINT'
```

or a user-owned file at `%USERPROFILE%\.config\sub\development-signing.json`:

```json
{"certificate_thumbprint":"YOUR_40_HEX_CHARACTER_THUMBPRINT"}
```

If another project already uses your development certificate, reuse its public
thumbprint value in the Sub-specific configuration file. Do not copy any
private key or password. Explicit `-Thumbprint` overrides the environment,
which overrides the user configuration. The signer validates the certificate's
validity period, code-signing EKU, and private-key availability when signing.

## Develop normally inside the signed shell

From a native Windows checkout using the supported installed toolchain:

```powershell
.\scripts\dev.ps1
```

This opens a child PowerShell with a process-scoped signing environment. Inside
it, run the normal commands from the appropriate project:

```powershell
cd native
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cd ..\apps\sub
mix sub.prereqs
mix test --warnings-as-errors
mix compile --warnings-as-errors
mix docs
```

For automation, `scripts/dev.ps1 -Run { ... }` runs a script block in the
scoped environment and restores the previous environment on exit. Check native
exit codes between multiple commands, as usual in Windows PowerShell 5.1.
For the independent consumer, set `SUB_NATIVE_MODE=source` as described in its
README. The signed workflow is for a repository checkout, not for building a
published Hex package. Close the signed shell to return to ordinary development.

The entrypoint signs and verifies a dependency-free compiler wrapper before
Cargo can execute it. The wrapper uses Cargo's `RUSTC_WRAPPER` mechanism and
rustc's structured artifact notifications to sign linked PE outputs before
Cargo executes build scripts, loads procedural macro DLLs or runs tests. It
preserves compiler diagnostics and rejects missing required artifact notices.
The prerequisite probe is signed between linking and execution; Mix checks the
already-signed guardian and test fixture before copying them. The existing
installer hashes the final signed bytes, verifies the installed copy, probes its
version, and only then publishes the installed manifest. No runtime operation
signs or modifies an executable. Workloads and vendor/toolchain binaries are
never automatically signed by Sub.

Signed caches live under `native/target/dev-signed/<identity>`. The identity
includes the selected certificate, exact pinned compiler and signing-tool
sources. Both host and target build products use this directory. The first
build is a separate cold build; later builds reuse it without routine cleaning.
Conflicting wrapper and output-directory overrides fail rather than mixing
caches. A certificate rotation selects a different cache; keep old retained
recovery decoders byte-identical, even if they can no longer run under a new
policy. Never re-sign installed, hash-addressed guardians in place.

The current supported Cargo workspace does not contain executable Rust doctests
or build scripts that independently invoke another compiler to produce PE files.
If either is introduced, qualify those additional output paths before using them
in the signed development workflow. Do not disable ordinary tests to avoid a
signing requirement. Custom Cargo configurations that override the signed output
layout or nest another compiler wrapper are outside this workflow.

## Verify and troubleshoot

From the repository root after a signed test build:

```powershell
$priv = 'apps/sub/_build/test/lib/sub/priv'
$manifest = Get-Content "$priv/installed-native.json" -Raw | ConvertFrom-Json
$guardian = Join-Path "$priv/native" $manifest.name
.\scripts\sign.ps1 -Path $guardian -VerifyOnly
Get-FileHash -LiteralPath $guardian -Algorithm SHA256
```

The manifest records `source-development-signed` provenance; its digest must
match the final signed file. Verification-only does not require the private key.
Signatures from a different signer, missing signatures, tampered bytes, expired
certificates, catalog-only signatures and unexpected verification errors are
rejected. Rebuild damaged cache artifacts; do not re-sign them in place. A
narrow, locale-dependent English untrusted-root exception permits the personal
certificate's specific trust-chain result where an App Control rule authorizes
that certificate. It does not establish trusted public Authenticode or guarantee
execution. Development signatures are not timestamped.

Run `tests/windows/signing_check.ps1 -Phase BeforeBuild` inside the signed shell
for certificate, signing, wrapper, and cold/warm build checks. After ordinary
Mix/Cargo tests and the independent consumer release have run, use
`-Phase AfterBuild` for read-only cache and installed-artifact verification.
The final check compares the exact content-addressed filename, provenance,
target, size, digest and signature of checkout, independent consumer and
assembled release installations against the signed Cargo build. It never
re-signs installed files. Run both phases from the same signed development
session and complete the normal test, dev and consumer builds between them.
Qualification requires real Windows execution; the script does not create test
certificates or install policy. The absence of a usable private key or suitable
EKU can be tested only with appropriate already-provisioned certificates.

For a blocked program, identify the exact executable, DLL or script and time.
On supported Windows versions, these are read-only diagnostics:

```powershell
CiTool.exe -lp
Get-WinEvent -FilterHashtable @{
    LogName = 'Microsoft-Windows-CodeIntegrity/Operational'
    Id = 3077, 3089
    StartTime = (Get-Date).AddMinutes(-15)
} | Select-Object TimeCreated, Id, Message
```

A block can name a linker, compiler, wrapper, build script, procedural macro,
prerequisite probe, fixture, or guardian. PowerShell execution policy or a
constrained language policy can also prevent the development entrypoint itself
from running; that requires administrator-approved tooling, not a bypass in
Sub. Report the actual block, including the signature result, rather than
assuming a particular executable is responsible.

## Future public release boundary

The protected [release staging workflow](../.github/workflows/release.yml) is
the reserved distribution-signing integration point. It uses a separate
release identity, trusted Authenticode and timestamp verification, exact-byte
provenance, native conformance, and independent package acceptance. Personal
certificate exceptions and signed development caches must never enter that
pipeline. Release manifest and staging tasks refuse an active personal signing
session. Nothing here creates a release certificate or publishes to GitHub or
Hex. Before the first public release, configure the protected release signing
provider/credentials, qualify the actual final signed artifacts, and authorize
publication separately. See [maintenance](maintenance.md) for the full gate.
