<p align="center">
  <img src="assets/sub_ind.svg" width="200" height="200" alt="SubInd" />
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" alt="GitHub repository" /></a>
  <a href="#license"><img src="https://img.shields.io/badge/license-MIT-64748b" alt="MIT License" /></a>
</p>

# SubInd · Independent controller

Use SubInd when a worker needs to survive a deployment, a controller crash
or a control-link interruption. A native guardian on the execution host
retains custody. Your application saves the original launch record so a
replacement controller can find the same worker and reconcile its effects.
The controller is BEAM-only: it has no native compiler, executable, local
installation discovery or dependency on the local provider.

For VM-bound local custody use
[Sub](https://github.com/nshkrdotcom/sub/tree/main/apps/sub). For local
Independent custody install
[SubIndLocal](https://github.com/nshkrdotcom/sub/tree/main/apps/sub_ind_local),
construct `SubIndLocal.client()`, then use this same `SubInd` API. The provider
adds local effects and `subd_ind`; it adds no second runtime, registry or ledger.

## Select a route explicitly

A remote client needs an authenticated agent route. The execution host runs
separately provisioned `sub-agent` and `subd_ind` and needs no Erlang runtime.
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
{:ok, client} = SubInd.Client.new(route: {:agent, host}, routes: %{host => route})
```

Construction validates the route without contacting the host or reading
credentials. Inspecting the client shows only its host. On a fresh namespace,
the first authorized plan establishes the generation. After that, use
`SubInd.capabilities(client, namespace_id)` to query the host.
Store anchors and exact launch
bytes, never clients, route secrets or provider modules. Missing routes and
`route: :local` are rejected by `SubInd.Client.new/1`.

## Start and recover one workload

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
`{:sub_ind, path: "../sub/apps/sub_ind"}`. Its only Sub product dependency is
`:sub_core`; neither requires Rust or native sources. The ordinary source
assembly path described in the workspace maintenance guide supplies detached
portable dependency declarations. Registry publication is separate.

```sh
cd apps/sub_ind
mix deps.get --check-locked
mix test --warnings-as-errors
```

Controller tests cover decisions, constructor refusals, deadlines and the
one OTP runtime. Local artifact, placement, custody and carrier tests live in
`apps/sub_ind_local`. Full qualification uses `mix qualify` from the workspace
root with provisioned host prerequisites.

## Guides

- [Getting started](guides/getting-started.md) — choose a route, persist a plan and launch once.
- [Recovery and leases](guides/recovery.md) — inspect original identity, take over and reconcile missing replies.
- [Remote execution](guides/remote-agent.md) — configure mutual TLS and pinned stdin/profile policy.
- [Windows networking](guides/windows-networking.md) — check listener, firewall and WSL connectivity.
- [Local provider](https://github.com/nshkrdotcom/sub/blob/main/apps/sub_ind_local/guides/getting-started.md) — provision local namespaces and migrate existing local callers.
- [Operations](https://github.com/nshkrdotcom/sub/blob/main/docs/maintenance.md) — qualify deployments and retire verified installations.

## License

Copyright © 2026 nshkrdotcom. Released under the [MIT License](LICENSE).
