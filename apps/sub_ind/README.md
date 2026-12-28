<p align="center">
  <img src="assets/sub_ind.svg" width="200" height="200" alt="SubInd" />
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" alt="GitHub repository" /></a>
  <a href="#license"><img src="https://img.shields.io/badge/license-MIT-64748b" alt="MIT License" /></a>
</p>

# SubInd · Independent

Use SubInd when a worker needs to survive a deployment, a controller crash
or a network interruption. A native guardian on the execution host keeps
the subprocess and its pipes open. Your application saves a launch record
so a replacement controller can find the same worker and check what happened.

For example, a service can reconnect after a deployment, check the last
accepted input offset and resume reading retained output. If the worker has
already stopped, inspect the final record before deciding whether to start
a replacement.

If the program should stop with the VM, use
[Sub](https://github.com/nshkrdotcom/sub/tree/main/apps/sub).

## How a session starts

The application and the guardian each keep part of the recovery record.
The application stores the intended launch. The guardian records what
actually happened. Together these records let a replacement controller
check whether a command started without running it twice.

| Step | Application responsibility |
| --- | --- |
| Plan | Choose a configured namespace, executable and limits. Save the returned recovery anchor, exact launch bytes and a fresh attachment ID together. |
| Prepare | Reserve capacity on the execution host using the saved plan. |
| Connect | Claim the prepared session with the saved attachment ID. |
| Start | Send the original launch bytes once. Keep the handle for I/O and control. |

## Check a local installation

After [configuring a private namespace](guides/getting-started.md), use its
16-byte ID to check the execution host and inspect capacity without launching
a workload.

```elixir
{:ok, client} = SubInd.Client.new(route: :local)
{:ok, capabilities} = SubInd.capabilities(client, namespace_id)
{:ok, admission} = SubInd.admission(client, namespace_id)
IO.inspect({capabilities["generation"], admission["capacity"]})
```

For execution on another host, the [native agent](guides/remote-agent.md)
accepts approved profiles over mutually authenticated TLS. The remote host
does not need Erlang.

## What survives a disconnect

By default the guardian retains the workload when the controller disconnects.
A lease can instead require periodic renewal. In either case, recovery needs
the original host, namespace, installation and saved session identity.
Captured output stays in bounded memory. A new connection cannot reconstruct
your application's state or replace a lost guardian.

If a start reply is missing, inspect the original session before acting.
Reconnecting fences the previous attachment. It never launches another copy
of the program. The [recovery guide](guides/recovery.md) explains how to
verify the previous claim, reconcile a start and distinguish a completed
workload from an unresolved reservation.

## Build from source

Source builds support x86-64 Linux (GNU) and Windows (MSVC). Use Elixir 1.18
or later, compiled for OTP 28 or later. The running OTP version must be at
least as new as the one used to build Elixir. The repository pins the Elixir,
OTP and Rust toolchains in `.tool-versions` and `native/rust-toolchain.toml`.
On Windows, use the signed development session in `scripts/dev.ps1` with
your approved signing certificate.

Keep the [workspace](https://github.com/nshkrdotcom/sub) layout intact.
Add `{:sub_ind, path: "../sub/apps/sub_ind"}` to a sibling project's
dependencies. Mix builds the native guardian, `subd_ind`. Run the app tests
from the repository root with the following commands.

```sh
cd apps/sub_ind
mix deps.get --only test
mix test --warnings-as-errors
```

Use `mix test --include slow` for the lifecycle tests on a host that supports
Independent placement. On Windows a restrictive parent Job can prevent
placement. Keep host policy enabled and inspect any existing reservation
before considering reclamation.

## Guides

- [Getting started](guides/getting-started.md) — provision storage, start a workload and manage output.
- [Recovery and leases](guides/recovery.md) — take over an existing session and resolve missing replies.
- [Remote execution](guides/remote-agent.md) — configure an authenticated client and select a pinned profile.
- [Operations](https://github.com/nshkrdotcom/sub/blob/main/docs/maintenance.md) — deploy helpers, inspect capacity and retire installations.

## License

Copyright © 2026 nshkrdotcom. Released under the [MIT License](LICENSE).
