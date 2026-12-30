<p align="center">
  <img src="assets/sub_ind_remote.svg" width="200" height="200" alt="SubIndRemote" />
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" alt="GitHub repository" /></a>
  <a href="#license"><img src="https://img.shields.io/badge/license-MIT-64748b" alt="MIT License" /></a>
</p>

# SubIndRemote

Use an authenticated client for recoverable workers. Install [SubRemote](../sub_remote/README.md) separately for Direct commands. The controller needs OTP TLS and no local Rust installation.
For local Independent workloads install [SubInd.Local](https://github.com/nshkrdotcom/sub/tree/main/apps/sub_ind).

## Select a route explicitly

A remote client needs an authenticated agent route. The execution host runs
`sub-agent` and, for Independent custody, `subd_ind`. It needs no Erlang runtime.
The controller starts OTP SSL through its application dependencies.
Supply absolute paths to the client certificate, key and CA file, plus the
lowercase SHA-256 hex digest of the approved profile. Replace the example
host and address with your agent’s DNS identity and reachable address.

```elixir
host = "exec.example.org"
route = %{
  address: "192.0.2.10",
  port: 9443,
  certfile: client_cert,
  keyfile: client_key,
  cacertfile: server_ca,
  profiles: %{"worker" => profile_sha256}
}
{:ok, client} = SubIndRemote.client(route: {:agent, host}, routes: %{host => route})
```

Construction validates the route without contacting the host or reading
credentials. Inspecting the client shows only its host. On a fresh namespace,
the first authorized plan establishes the generation. After that, use
`SubInd.capabilities(client, namespace_id)` to query the host.
Store anchors and exact launch
bytes, never clients, route secrets or provider modules. Missing routes and
`route: :local` are rejected by `SubIndRemote.client/1`.

## Start and recover one Independent workload

| Step | Application responsibility |
| --- | --- |
| Plan | Select an approved profile and explicit limits. Save the recovery anchor, exact launch bytes and fresh attachment ID together. |
| Prepare | Reserve capacity on the selected execution host using that saved plan. |
| Connect | Claim the prepared session with the saved attachment ID. |
| Start | Send the original launch bytes once and retain the handle for data and control. |

By default the guardian retains the workload on disconnect. A lease can
instead require renewal. Recovery needs the original host, namespace,
installation, generation, intent and authorized claim. A successful takeover
fences the old attachment, but a previously admitted physical write can still
complete. Reconcile its original operation and accepted prefix.

Captured output is bounded. A guardian can also own a service with closed
stdin and discarded output, or capture diagnostics while application RPC
uses another channel. The profile must explicitly authorize closed stdin.
A connection cannot reconstruct application state or replace a lost guardian.

## Build and test the controller

Use Elixir 1.18 or later built for OTP 28 or later, with the repository pins
in `.tool-versions`. In a checkout, add
`{:sub_ind_remote, path: "../sub/apps/sub_ind_remote"}`. Its internal dependencies are `:sub_ind_core`, `:sub_agent` and
`:sub_core`; none requires Rust or native sources. The ordinary source
assembly path described in the workspace maintenance guide supplies detached
portable dependency declarations. Registry publication is separate.

```sh
cd apps/sub_ind_remote
mix deps.get --check-locked
mix test --warnings-as-errors
```

Controller tests cover decisions, constructor refusals, deadlines and the
one OTP runtime. Local artifact, placement, custody and carrier tests live in
`core/sub_ind`. Full qualification uses `mix qualify` from the workspace
root with provisioned host prerequisites.

## Guides

- [Getting started](https://github.com/nshkrdotcom/sub/blob/main/core/sub_ind_core/guides/getting-started.md) — choose a route, persist a plan and launch once.
- [Recovery and leases](https://github.com/nshkrdotcom/sub/blob/main/core/sub_ind_core/guides/recovery.md) — inspect original identity, take over and reconcile missing replies.
- [Remote execution](guides/remote-agent.md) — configure mutual TLS and pinned stdin/profile policy.
- [Windows networking](guides/windows-networking.md) — check listener, firewall and WSL connectivity.
- [Local provider](https://github.com/nshkrdotcom/sub/blob/main/apps/sub_ind/guides/getting-started.md) — provision local namespaces and migrate existing local callers.
- [Operations](https://github.com/nshkrdotcom/sub/blob/main/docs/maintenance.md) — qualify deployments and retire verified installations.

## License

Copyright © 2026 nshkrdotcom. Released under the [MIT License](LICENSE).
