# Standalone port-only consumer

Development check for the VM-linked product. Run it on each target with
its own built witness. Independent custody has a separate
[consumer](../ind_only) and must be exercised independently.

This project depends on `apps/sub` and uses only Sub's public direct-session API.
The consumer uses the native source build without a NIF companion.
On Windows use the repository's signed development session (`scripts/dev.ps1`).

The repository-owned qualification uses the existing native startup fixture as
an external process witness. Build it with the pinned toolchains (on Windows,
inside `scripts/dev.ps1`'s signed development session):

```sh
cd native
cargo build --release --locked --example startup_fixture
cd ../integration/port_only
elixir qualify.exs ../../native/target/release/examples/startup_fixture
```

Use the actual native cache path if `CARGO_TARGET_DIR` is set. For example,
from the consumer directory in the signed PowerShell session:

```powershell
elixir qualify.exs (Join-Path $env:CARGO_TARGET_DIR 'release\examples\startup_fixture.exe')
```

The command fetches the consumer's test and production dependencies, runs its
standalone tests with warnings as errors, and assembles a fresh production OTP
release in a fixture-created private temporary directory. It executes the
assembled launcher from outside the checkout with an OS-only PATH. The smoke
checks the release-local manifest and native executable. The runner compares
actual OTP runtime-root, application priv and helper paths against the fresh
assembly by native filesystem object identity (including Windows short-name
aliases), with positive and negative controls. It also checks ordinary argv
(including a filename with spaces), stdin completion, ordered close, output,
local detach/attach, immutable final result and forgetting. It refuses public
independent lifetime selection and unsupported containment.

The release-hold witness starts the actual assembled release and launches a
finite native fixture as a default direct workload. It ignores stdin and EOF.
Closing a pipe cannot satisfy the custody check.
The release reports the VM and workload identities. The external runner pins
both processes with pidfds or Windows handles and rechecks both identities.
Only then does it open the gate for the workload to publish its PID and fresh
token. The VM verifies that marker and running status before authorizing the
runner to terminate only the VM. Both exact exit waits must complete before
either fallback deadline. No missing-PID check substitutes for a wait.
The fixture is never copied into the release. This test is unconditional on both
Windows and Linux; it does not require independent placement or Job breakaway.

Success emits `SUB_CONSUMER_QUALIFICATION_PASS` and removes only the fresh
private output. Failure exits nonzero and preserves that output for local
investigation. The VM and workload have finite fallback deadlines; these never
count as successful custody observations. Do not upload private release
contents (including its generated cookie). Both GitHub matrix jobs run the
same qualification command.

`release_smoke/0` remains usable separately for the in-release checks; only the
qualification command independently binds the observed paths to its assembly.
`release_hold/0` requires the external fixture and runner handshake in `qualify.exs`.

The release configuration uses the current-only build-time assembly steps in
`apps/sub/scripts/release.exs`. Before ordinary Mix assembly, those steps stage
only the verified current native executable and its manifest. After Mix copies
the build application, the fresh release's copied `priv` is replaced with that
allowlist and verified again. The completed release contains no historical
helpers or receipts, test fixtures, or other build residue. Mix can transiently
copy residue into the new assembly directory; a failed assembly is not a
publishable output. The steps require a new output directory and never remove
files from the persistent build installation. Repeated builds may reuse the
same build cache, but use separate new release outputs. The release smoke also
checks that the private transport reply-loss hook is absent in the consumer's
compiled release code.

The assembled source-built release includes its native executable and ERTS.
It does not require Mix or Rust at runtime. This local exercise is not public
distribution qualification. The smoke test exercises Linux group cleanup when
advertised and checks the default root scope separately. The VM-death trial uses the default Linux root or
Windows private Job.
