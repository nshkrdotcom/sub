<p align="center">
  <img src="assets/harbor.svg" width="200" height="200" alt="Sub" />
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" alt="GitHub repository" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-64748b" alt="MIT License" /></a>
</p>

# Sub

Sub runs external programs from Elixir. You can capture a command’s output,
stream a large file through a program, or keep a worker running across
controller restarts. A native guardian starts the process, owns its exact
execution scope, manages the streams you select and reports how it exited.

The first decision is what should happen to the program if your Elixir VM stops.

## Choose a lifetime

| If your application needs to… | Use | When the controller exits |
| --- | --- | --- |
| Run a command, transform a file or manage a worker tied to the current VM | [Sub · Direct](apps/sub/README.md) | The guardian watches the original VM and stops the owned workload on VM loss. |
| Keep a service available across controller restarts | [SubInd · Independent](core/sub_ind/README.md) | The guardian can retain the session for a new controller or stop it when its lease expires. |

Start with Direct for ordinary commands. Choose Independent when you can
persist a launch record and want to recover control of the same workload.
Reconnecting restores access to the process. Your application remains
responsible for its own state.

## Run a command

With Direct installed, use an absolute executable path and pass arguments
as a list. This example assumes Git is on a trusted PATH.

```elixir
git = System.find_executable("git") || raise "Install Git first"

{:ok, output} =
  Sub.run(git, ["--version"],
    timeout: 5_000,
    max_input_bytes: 0,
    max_output_bytes: 8_192
  )

IO.inspect({output.result.root_exit, output.stdout, output.stderr})
```

A completed command can have a nonzero exit code. For larger output,
`Sub.stream!(["git", "log", "--oneline"])` feeds binary chunks into an Elixir
pipeline. For a conversation with a running child, open a session and control
when to send input, acknowledge output and close stdin.

- [Direct examples](apps/sub/guides/getting-started.md) cover commands, streaming and two-way I/O.
- [Local Independent setup](core/sub_ind_local/README.md) covers the native provider and private storage.
- [Independent workflow](core/sub_ind/guides/getting-started.md) covers planning and the first launch.
- [Controller recovery](core/sub_ind/guides/recovery.md) explains what to do after losing a reply or a connection.
- [Remote execution](core/sub_ind/guides/remote-agent.md) uses an authenticated native agent and approved profiles on a host without Erlang.

## Choose an interface

| Task | Start here | What you get |
| --- | --- | --- |
| Capture a bounded result | `Sub.run/3` | Exit details, stdout and stderr |
| Pipe stdout into an Elixir pipeline | `Sub.stream!/2` | Binary chunks on demand. A nonzero exit raises. |
| Process chunks and keep the final status | `Sub.reduce/4` | Your accumulator, stderr and the final result |
| Exchange messages with a worker | `Sub.spawn/3` | A handle for reads, writes and process control |
| Recover a live worker after a VM restart | `SubInd.plan/5` | A launch record to save before reserving or starting the worker |

Choose streams independently of lifetime. Use managed binary pipes for a CLI,
`stdin: :closed, stdout: :discard, stderr: :discard` for custody of a service
with its own application channel, or capture only stderr for diagnostics.
External RPC stays between your application and the worker. Sub does not
authenticate that channel or infer application success from pipe delivery.
Programs that expect a terminal, screen resizing or interactive job control
need a PTY, which Sub does not yet provide.

## How ownership works

The four packages have one copy of the shared contracts and one Independent
controller runtime. The two execution APIs remain `Sub` and `SubInd`.

| Package | Install for | Runtime dependencies and helper |
| --- | --- | --- |
| [`sub_core`](core/sub_core/README.md) | Shared contracts, wire and session algorithms | BEAM code only; no native compiler |
| [`sub`](apps/sub/README.md) | Direct local custody | `sub_core`, verified `subd` |
| [`sub_ind`](core/sub_ind/README.md) | Independent controller for remote and local workers | `sub_core`, OTP TLS; no native installation |
| [`sub_ind_local`](core/sub_ind_local/README.md) | Local Independent custody | `sub_ind`, `sub_core`, verified `subd_ind` |

The remote execution host separately deploys `sub-agent` and `subd_ind`.
Direct remains local. All products can be installed together without a
duplicate controller or shared-module copy. Direct handles belong to the original VM. For
Independent recovery, save the launch record before you start the worker.

On Linux the default scope is the root process. An explicit process group
also covers descendants that stay in that group. On Windows a private Job
defines the scope. A root exit, the end of an output stream and confirmed
cleanup are separate observations. Check the final result before releasing
resources or assuming a workload has stopped.

## Build from source

Source builds support x86-64 Linux (GNU) and Windows (MSVC). Use Elixir 1.18
or later, compiled for OTP 28 or later. The running OTP version must be at
least as new as the one used to build Elixir. The repository pins the Elixir,
OTP and Rust toolchains in `.tool-versions` and `native/rust-toolchain`.
On Windows, use the signed development session in `scripts/dev.ps1` with
your approved signing certificate.

For checkout development, keep the layout intact and use the products you
need. A local Independent application declares the provider; code that
directly calls both public APIs can declare all three dependencies explicitly.

```elixir
defp deps do
  [
    {:sub, path: "../sub/apps/sub"},
    {:sub_ind, path: "../sub/core/sub_ind"},
    {:sub_ind_local, path: "../sub/core/sub_ind_local"}
  ]
end
```

For a remote-only controller, declare `sub_ind` and omit `sub` and
`sub_ind_local`. It compiles and starts without Rust, native sources or a
local executable. Native source builds use only the corresponding product's
compiler and install into that application's `priv` directory.

To assemble detached source packages, start at the repository root. Fetch
the locked dependencies from inside `native` so rustup uses the pinned
toolchain. Skip the fetch if `mix qualify` has already populated the cache.

```sh
cd native
cargo fetch --locked
cd ..
elixir scripts/qualify.exs assemble OUT
```

Choose a new directory for `OUT`. [Assembly](docs/maintenance.md#supported-deployment)
produces Mix source packages and staged consumers for testing unreleased
combinations. It does not publish anything to Hex.

## Migrate local Independent callers

Add `:sub_ind_local`, then construct local clients explicitly:

```elixir
{:ok, local} = SubIndLocal.client()
{:ok, named_local} = SubIndLocal.client(host_id: "worker-host")
```

`SubInd.Client.new/1` now requires an explicit authenticated agent route.
Missing or `:local` routes return `:invalid_spec` at `:route`. A manually
constructed local client without the trusted provider returns
`:unsupported_capability` at `:route` before admission or discovery.
There is no route fallback. Keep anchors as data; never persist clients or
their provider and credential fields.

Move `:independent_namespaces` configuration to `:sub_ind_local`. The existing
host default remains `Application.get_env(:sub_ind, :host_id, "local")`.
Use `:code.priv_dir(:sub_ind_local)` for the current Independent installation.
Retain original installations and pins for live or unresolved work; a new
filename or application name is not evidence that the binary is compatible.
See [maintenance](docs/maintenance.md#custody-and-failure-boundaries).

For a local build, run these commands from the repository root.

```sh
mix deps.get --check-locked
mix ci
```

See [deployment and maintenance](docs/maintenance.md) for verified helper
installation, namespace provisioning and release assembly. The
[combined example](integration/combined/mix.exs) demonstrates both products
in one release.

## Testing and qualification

Run `mix ci` from the repository root for routine workspace checks.
Use `mix test --warnings-as-errors` inside an app for a focused run.
Branch pushes and pull requests run `mix qualify --routine` on Linux and
Windows. This adds native feature checks, formatting, Clippy and the default
Rust tests to the workspace checks. For the full release matrix, run the
following command from the repository root, or choose **Run workflow** in
GitHub Actions. Tag pushes also run the full matrix.

```sh
mix qualify
```

Use the signed development session on Windows. The command builds the native
artifacts, checks the Rust dependency boundaries, runs the Mix and native
suites, exercises the wire protocol and process custody, then verifies
assembled releases and isolated source builds. It includes slow, measurement
and network cases and enables the Independent helper turnover tests.

An unrestricted Windows host can prove that an Independent guardian survives
controller exit. A restricted host with `SUB_TEST_PLACEMENT_POLICY=allow-restricted`
can prove safe refusal. Record which placement was exercised when reporting
results. See [qualification details](docs/maintenance.md#qualification).

The native policy crate uses `no_std` and forbids unsafe code. For the
current architecture, see [Foundation boundaries](docs/foundation.md).

## Research

These documents propose future verification work. The current implementation
has no formal verification claim.

- [Sub Authority Evidence and Effects](docs/horizon/Sub_Authority_Evidence_and_Effects.md)
- [Sub Core Laws](docs/horizon/Sub_Core_Laws.md)
- [Sub Theory of Effectful Authority](docs/horizon/Sub_Theory_of_Effectful_Authority.md)
- [Sub Verification and Testing](docs/horizon/Sub_Verification_and_Testing.md)

## License

Copyright © 2026 nshkrdotcom. Released under the [MIT License](LICENSE).
