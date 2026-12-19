# Standalone port-only consumer

This project depends on `apps/sub` and uses only Sub's public direct-session API.
It uses the native source build, without a NIF companion or a library test fixture.
On Windows use the repository's signed development session (`scripts/dev.ps1`).

From this directory, with the pinned native and BEAM toolchains:

```sh
mix test --warnings-as-errors
MIX_ENV=prod mix release --path /absolute/private/new-release-output
```

On Windows set `MIX_ENV=prod` in PowerShell and choose a new absolute private
output path. Never assemble over a previously assembled or running release. Existing
fetched dependency sources and private native compilation caches may be reused.
The consumer keeps its own Mix build directory and lockfile.

Run the assembled release launcher with `eval SubPortConsumer.release_smoke()`
from outside the checkout. It checks the release-local native manifest and
executable, ordinary argv (including a filename with spaces), stdin completion,
ordered close, output, local detach/attach, immutable final result and forgetting.
It refuses public independent lifetime selection and unsupported containment.

The `eval SubPortConsumer.release_hold()` entrypoint holds a default direct
session for an external process-death witness. The harness must positively
observe the VM and root alive, terminate the exact VM, and observe the root exit.
The held session has a finite deadline as a failure safeguard, not a substitute
for observing VM-death cleanup.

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
