# Standalone port-only consumer

This project depends on `apps/sub` and uses only Sub's public direct-session API.
It uses the native source build, without a NIF companion or a library test fixture.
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
finite sleeping native fixture as a default direct workload. That workload
ignores stdin, including EOF; it cannot pass merely because a pipe closed.
The release publishes its own and the workload's OS identities after verifying
liveness and the exact workload readiness marker. The external runner pins
both original processes using the existing pidfd or Windows handle witnesses,
rechecks identity, terminates only the VM, and requires both exact exit waits
before either fallback deadline. No missing-PID check substitutes for a wait.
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
`release_hold/0` is an internal
qualification entrypoint, now requiring the external fixture and marker paths
provided by `qualify.exs`. External bridge callers should switch to the
repository command rather than independently implementing the witness.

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
distribution qualification. Linux owns the root only; Windows owns a private Job.
