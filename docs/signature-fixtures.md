# Native Windows signature policy fixtures

`scripts/signature-fixtures.ps1` executes the canonical release verifier against
real signed PE files. It requires native Windows, a pinned PowerShell executable,
a pinned SignTool executable, two distinct existing trusted code-signing
certificates with usable private keys, an approved HTTPS RFC3161 timestamp
service, and unsigned x86_64 and aarch64 PE inputs from the actual native build.
The runner creates no credential and changes no trust store. A missing credential
or inaccessible timestamp service fails the fixture setup; it is not a passing
negative test.

Run from the Sub source root, with absolute paths:

```powershell
powershell.exe -NoProfile -NonInteractive -File scripts/signature-fixtures.ps1 -Inputs ABS_INPUTS_JSON -Output ABS_FRESH_OUTPUT
```

The input object uses schema `sub.signature-fixtures/1` and these fields:

| Field | Required value |
|---|---|
| `release_script` | Object with absolute `path` to the canonical `scripts/release-sign.ps1` and its independently approved lowercase `sha256` |
| `powershell` | Object with absolute executable `path` and approved lowercase `sha256` |
| `signtool` | Object with absolute executable `path` and approved lowercase `sha256` |
| `publisher_a` | Uppercase 40-character thumbprint authorized by the tested release policy |
| `publisher_b` | Distinct uppercase 40-character thumbprint; its native chain must also be trusted so the negative cut tests publisher policy |
| `store_location` | `CurrentUser` or `LocalMachine` |
| `store_name` | Existing Windows certificate store name |
| `timestamp_url` | Approved HTTPS RFC3161 service |
| `targets` | Exactly two entries named `x86_64-pc-windows-msvc` and `aarch64-pc-windows-msvc`, each with absolute unsigned PE `path` and approved lowercase `sha256` |

The output directory must not already exist. Original input files remain
unchanged. Every case operates on a private copied PE. The output retains each
actual signed or intentionally damaged fixture, exact invoked command arguments,
bounded diagnostics, actual exit status, input and tool identities, per-assertion
receipts and any unresolved command identity. It does not manufacture a signature
or a successful verification result.

There are nine assertions for each PE machine target:

1. A single authorized timestamped signature is accepted with a signer count of one.
2. Two nested authorized timestamped signatures are accepted with a count of two.
3. Two top-level `WIN_CERTIFICATE` records are accepted with a count of two.
4. A native-trusted nested signature by publisher B is rejected by publisher A's policy.
5. Signing mode preserves the bytes of that already signed, rejected artifact.
6. A nested signature without its own timestamp is rejected after the independent native trust precondition succeeds.
7. A change to hashed image bytes after signing is rejected.
8. Verification under the opposite PE machine target is rejected.
9. An artifact reached through an ancestor directory junction is rejected.

For the top-level case, the fixture appends the actual signed certificate record
and updates the PE security-directory size. It relies on real SignTool and the
canonical verifier to establish the expected result. If the native result differs,
the cell fails and requires a recorded source or fixture correction; the runner
does not reinterpret the case as supported or skip it.

`results.json` uses schema `sub.signature-fixture-results/1`. Its `assertions`
array contains actual `executed_passed` or `executed_failed` observations. All 18
must pass and `unresolved` must be empty. Source inspection and successful creation
of this script are not native signature qualification.

## Producer signing configuration

`scripts/native_bundle.exs --signing ABS_SIGNING_JSON` accepts exactly:

```text
policy_id
powershell
powershell_sha256
publisher_thumbprint
release_script_sha256
signtool
signtool_sha256
store_location
store_name
timestamp_url
```

The two tool paths are absolute and their digests are approved actual bytes. The
release-script digest pins the producer's own canonical script under the source
root. All three identities are checked before and after each signing or verification
invocation. Existing failed signatures are retained for investigation; the producer
does not erase them and call a new signature a successful correction.

Run release signing with the approved publisher and timestamp service.

```powershell
powershell.exe -NoProfile -NonInteractive -File scripts/release-sign.ps1 -Path ABS_FINAL_PE -Target NATIVE_WINDOWS_TARGET -SignTool ABS_SIGNTOOL -Thumbprint APPROVED_PUBLISHER -PolicyId APPROVED_POLICY -StoreLocation CurrentUser -StoreName My -TimestampUrl APPROVED_HTTPS_TIMESTAMP -Receipt ABS_FRESH_RECEIPT
```

Use `-VerifyOnly` for existing signatures. Development signing is separate.
