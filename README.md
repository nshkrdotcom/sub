<p align="center">
  <a href="apps/sub"><img src="assets/sub.svg" width="200" height="200" alt="Sub" /></a>
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img alt="GitHub" src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" /></a>
  <a href="LICENSE"><img alt="MIT License" src="https://img.shields.io/badge/license-MIT-64748b" /></a>
</p>

# sub

## Native reboot branch

This branch builds a standalone OTP packet transport. It cannot launch or
recover a workload yet. The Elixir applications and consumer describe the
target contract. Use main for the complete pre-reboot system. Do not use
old installed helpers to qualify this branch.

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
that replies after root exit. This branch exposes no workload API.

For the separate Linux cgroup v2 case, run from native in a systemd user session
with delegation enabled. This creates a fresh child cgroup inside a transient
service and requires explicit cleanup by the witness.

```sh
systemd-run --user --pipe --wait --collect --working-directory="$PWD" -p Delegate=yes -p RuntimeMaxSec=45s --setenv=PATH="$PATH" "$(command -v cargo)" test --offline --locked --test custody -- --delegated
```

### Linux user-service custody check

From `native` in a systemd user session with cgroup v2, run the optional
[service witness](native/tests/custody/service.py) with Python 3.11+ and
the distribution's python3-dbus. The witness passes three separate pipe
descriptors to a transient service. It verifies delegation before releasing
the workload, disconnects from D-Bus and kills only the guardian. The user
manager must clean up a descendant that escaped the process group. This check
also requires rejection on missing delegation and on requester EOF at startup.

```sh
set -eo pipefail
exe=$(cargo test --locked --no-run --test custody --message-format=json | python3 -c 'import sys,json; print(next(r["executable"] for r in map(json.loads,sys.stdin) if r.get("executable")))')
python3 -I tests/custody/service.py "$exe"
```

The Python requester is test-only. The service profile needs a living user
manager. Ordinary group mode supplies no equivalent guardian-loss guarantee.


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
