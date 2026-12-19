# Standalone port-only consumer

This project depends on `apps/sub` and uses only Sub's public direct-session API.
It uses the native source build, without a NIF companion or a library test fixture.
On Windows use the repository's signed development session (`scripts/dev.ps1`).

From this directory, with the pinned native and BEAM toolchains:

```sh
mix test --warnings-as-errors
MIX_ENV=prod mix release
```

On Windows set `MIX_ENV` for the release invocation in PowerShell. Existing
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

The assembled source-built release includes its native executable and ERTS.
It does not require Mix or Rust at runtime. This local exercise is not public
distribution qualification. Linux owns the root only; Windows owns a private Job.
