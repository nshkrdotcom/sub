<p align="center">
  <a href="apps/sub"><img src="assets/sub.svg" width="200" height="200" alt="Sub" /></a>
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img alt="GitHub" src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" /></a>
  <a href="LICENSE"><img alt="MIT License" src="https://img.shields.io/badge/license-MIT-64748b" /></a>
</p>

# sub

## Native reboot branch

This branch builds an OTP packet transport and a native execution library.
Each execution owns a Linux process group or a Windows kill-on-close Job.
Windows accepts three supplied pipes or a caller-owned ConPTY. The Elixir
applications and consumer still describe the target contract. Use main for
the pre-reboot system. Do not use old installed helpers to qualify this branch.

The [execution owner](native/src/lifecycle.rs) observes root exit concurrently
with a caller-supplied stop future. A stop decision is preserved independently
of native status. An observed exit freezes execution time even while a
descendant holds output open. The caller controls grace, force and drain.
Root exit alone cannot establish containment cleanup or final publication.

The [drain operation](native/src/drain.rs) appends to preallocated storage
until EOF, buffer exhaustion or an absolute deadline. Completed reads survive
cancellation. Check population independently through the owned Windows Job
or a fresh, exclusively delegated Linux cgroup v2 directory. An ordinary
process group reports unverified population. The caller retains custody
while cleanup remains uncertain.

The [native package](native) wraps inherited pipe handles with Tokio and
frames binary packets with tokio-util. The [OTP example](native/examples/beam.exs)
starts real helper processes, verifies exact packet contents and checks shutdown.
Its echo and empty termination packet are test-only. The example does not
authenticate or interpret Sub session frames.

### Workload custody experiment

The [custody integration target](native/tests/custody) runs during cargo test.
It launches only itself. An independent witness kills the launcher and observes
the root and descendant. Windows uses a kill-on-close Job. Linux uses a parent
death signal for the root. The witness must clean up surviving descendants.
The target also tests real pipe saturation, launch rejection and a descendant
that replies after root exit. No Elixir workload API is wired up yet.

For the separate Linux cgroup v2 case, run from native in a systemd user session
with delegation enabled. This creates a fresh child cgroup inside a transient
service and requires explicit cleanup by the witness.

```sh
systemd-run --user --pipe --wait --collect --working-directory="$PWD" -p Delegate=yes -p RuntimeMaxSec=45s --setenv=PATH="$PATH" "$(command -v cargo)" test --offline --locked --test custody -- --delegated
```

### Run the transport checks

Use Rust 1.98.0 and Elixir 1.20.5 compiled for OTP 29 with OTP 29.1.2.
On Linux, from `native` run

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --locked --release --example beam
elixir examples/beam.exs target/release/examples/beam
```

On Windows with an existing Sub development signing configuration, run
from the repository root in Windows PowerShell

```powershell
.\scripts\dev.ps1 -Run {
    Push-Location native
    try {
        cargo fmt --all --check
        if ($LASTEXITCODE) { throw 'Formatting failed' }
        cargo clippy --locked --all-targets -- -D warnings
        if ($LASTEXITCODE) { throw 'Clippy failed' }
        cargo test --locked
        if ($LASTEXITCODE) { throw 'Tests failed' }
        cargo build --locked --release --example beam
        if ($LASTEXITCODE) { throw 'Build failed' }
        $exe = Join-Path $env:CARGO_TARGET_DIR 'release\examples\beam.exe'
        & $env:SUB_DEV_SIGN_SCRIPT -Path $exe -VerifyOnly
        elixir examples/beam.exs $exe
        if ($LASTEXITCODE) { throw 'Port check failed' }
    } finally { Pop-Location }
}
```

The negative tests intentionally emit a length error and, on Windows, an
invalid-parameter error for a synchronous pipe. The driver requires those
children to fail and the valid concurrent exchanges to succeed. The CI
workflow covers this transport milestone only.

## License

MIT - Copyright (c) 2026 nshkrdotcom. See [LICENSE](LICENSE).
