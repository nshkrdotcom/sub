<p align="center">
  <img src="assets/sub.svg" width="200" height="200" alt="Sub" />
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" alt="GitHub repository" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-64748b" alt="MIT License" /></a>
</p>

# Sub

Sub runs external programs from Elixir. You can capture a command’s output,
stream a large file through a program, or keep a worker running across
controller restarts. A native guardian starts the process, manages its pipes
and reports how it exited.

The first decision is what should happen to the program if your Elixir VM stops.

## Choose a lifetime

| If your application needs to… | Use | When the controller exits |
| --- | --- | --- |
| Run a command, transform a file or manage a worker tied to the current VM | [Sub · Direct](apps/sub/README.md) | The guardian watches the original VM and stops the owned workload on VM loss. |
| Keep a service available across controller restarts | [SubInd · Independent](apps/sub_ind/README.md) | The guardian can retain the session for a new controller or stop it when its lease expires. |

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
- [Independent setup](apps/sub_ind/guides/getting-started.md) covers private storage and the first launch.
- [Controller recovery](apps/sub_ind/guides/recovery.md) explains what to do after losing a reply or a connection.
- [Remote execution](apps/sub_ind/guides/remote-agent.md) uses an authenticated native agent and approved profiles on a host without Erlang.

## Choose an interface

| Task | Start here | What you get |
| --- | --- | --- |
| Capture a bounded result | `Sub.run/3` | Exit details, stdout and stderr |
| Pipe stdout into an Elixir pipeline | `Sub.stream!/2` | Binary chunks on demand. A nonzero exit raises. |
| Process chunks and keep the final status | `Sub.reduce/4` | Your accumulator, stderr and the final result |
| Exchange messages with a worker | `Sub.spawn/3` | A handle for reads, writes and process control |
| Recover a live worker after a VM restart | `SubInd.plan/5` | A launch record to save before reserving or starting the worker |

Both products use binary pipes. Programs that expect a terminal, screen
resizing or interactive job control need a PTY, which Sub does not yet provide.

## How ownership works

Each app uses [SubCore](core/sub_core) for shared protocol and session logic.
Direct uses `subd` and Independent uses `subd_ind`. The products can run together,
but each handle belongs to the app that created it.

On Linux the default scope is the root process. An explicit process group
also covers descendants that stay in that group. On Windows a private Job
defines the scope. A root exit, the end of an output stream and confirmed
cleanup are separate observations. Check the final result before releasing
resources or assuming a workload has stopped.

## Build from source

Source builds support x86-64 Linux (GNU) and Windows (MSVC). Use Elixir 1.18
or later, compiled for OTP 28 or later. The running OTP version must be at
least as new as the one used to build Elixir. The repository pins the Elixir,
OTP and Rust toolchains in `.tool-versions` and `native/rust-toolchain.toml`.
On Windows, use the signed development session in `scripts/dev.ps1` with
your approved signing certificate.

Keep the checkout layout intact. Each app uses a path dependency on
`core/sub_core` and builds its native helper from the same revision. In a
sibling Mix project, include either or both dependencies as needed.

```elixir
defp deps do
  [
    {:sub, path: "../sub/apps/sub"},
    {:sub_ind, path: "../sub/apps/sub_ind"}
  ]
end
```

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
For the full Linux or Windows check, run the same command as GitHub Actions
from the repository root.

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
