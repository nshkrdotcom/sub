# Windows release signing checks

Run these checks on a Windows release host when qualifying
[`release-sign.ps1`](../scripts/release-sign.ps1). For local development,
use the [development wrapper](maintenance.md#windows-signing).

The release host needs two distinct, trusted code-signing certificates
with private keys and an approved HTTPS timestamp service. The second
publisher must pass Windows trust checks so that rejection tests the
publisher restriction. The script works on copies of unsigned binaries.
It leaves the originals and the certificate stores alone.

## Check the release signer

Prepare a JSON file with `schema` set to `sub.signature-fixtures/1`.

| Field | Value |
| --- | --- |
| `release_script`, `powershell`, `signtool` | Each has an absolute `path` and its approved lowercase `sha256` |
| `publisher_a`, `publisher_b` | Authorized and alternative publisher thumbprints, each 40 uppercase hexadecimal digits |
| `store_location`, `store_name` | `CurrentUser` or `LocalMachine` and the certificate store name |
| `timestamp_url` | Approved RFC 3161 HTTPS endpoint |
| `targets` | Keys `x86_64-pc-windows-msvc` and `aarch64-pc-windows-msvc`, each with the unsigned executable's absolute `path` and lowercase `sha256` |

Run from the Sub checkout. Give the script a fresh output directory.

```powershell
.\scripts\signature-fixtures.ps1 -Inputs C:\release\inputs.json -Output C:\release\signer-checks
```

Check the exit code and all 18 assertions in `results.json`. For each
target the signer must accept one authorized signature, two nested
signatures and two top-level certificates. It must reject a second
publisher, a missing timestamp, changed image bytes, a different target
and a directory junction. Signing an already rejected file must leave its
bytes unchanged. Keep the output directory for diagnosis if a check fails.

## Seal the bundle

The producer uses a separate `--signing` JSON file. Supply `policy_id`,
`publisher_thumbprint`, `store_location`, `store_name` and `timestamp_url`.
Use absolute paths for `powershell` and `signtool`. Pin both tools and
the checkout's release script with `powershell_sha256`, `signtool_sha256`
and `release_script_sha256`. The producer verifies those identities before
and after each invocation and seals the digest of the signed executable.
