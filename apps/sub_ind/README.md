<p align="center">
  <img src="assets/sub_ind.svg" width="200" height="200" alt="SubInd.Local" />
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" alt="GitHub repository" /></a>
  <a href="#license"><img src="https://img.shields.io/badge/license-MIT-64748b" alt="MIT License" /></a>
</p>

# SubInd.Local · local Independent provider

Install `:sub_ind` from `apps/sub_ind` for use when an Independent worker runs on the same host as its
BEAM controller. This package owns the verified `subd_ind` helper, its native
compiler and manifest, local namespace management, Linux Unix sockets and the
Windows named-pipe Port bridge. It depends on `:sub_ind_core` and `:sub_core` and
uses their one controller runtime and canonical public contracts.

```elixir
{:ok, client} = SubInd.Local.client()
```

Creating the client performs no installation, discovery or native invocation.
Use `SubInd.plan/5` for the first launch in a provisioned namespace. Once its
generation exists, `SubInd.capabilities(client, namespace_id)` reports the
installation and limits.

The only option is `host_id: host`. It defaults to
`Application.get_env(:sub_ind_core, :host_id, "local")`. The client keeps
`route: :local` and binds the trusted provider. All execution and recovery
operations continue to use `SubInd`.

## Install and configure

In the repository layout, declare
`{:sub_ind, path: "../sub/apps/sub_ind"}`. The product
includes the shared `SubInd` controller. Use Elixir
1.18 or later with the pinned OTP and Rust toolchains. Source builds support
x86-64 Linux GNU and Windows MSVC. Windows native development runs inside the
approved signing session from `scripts/dev.ps1`.

The product-specific `:sub_ind_native` compiler installs `subd_ind` in
this app's `priv` using `installed-native.json` and an immutable content-named
file. It never uses `:sub_ind_core` priv as a fallback. See the [workspace source
assembly and release commands](https://github.com/nshkrdotcom/sub/blob/main/docs/maintenance.md#supported-deployment) for detached packages; no Hex availability is
implied by checkout examples.

Follow [Getting started](guides/getting-started.md) to provision private
namespaces, pin the exact installed artifact, plan and persist a launch, and
handle recovery. Configuration belongs to
`config :sub_ind, :independent_namespaces, bindings`.

## Interaction and lifetime

Choose managed pipes, closed/discarded stdio, or selected diagnostic capture.
The guardian always owns the workload. An external application channel does
not pass through the guardian and needs independent authentication and stale
controller fencing. A disconnected guardian has zero current BEAM connections
and can survive under its retain or lease policy.

Linux root/group evidence and Windows Job evidence remain different.
A successful `kill` request is not cleanup proof. Keep the original anchor,
namespace generation and installation until their separate obligations are
settled. See [controller recovery](https://github.com/nshkrdotcom/sub/blob/main/core/sub_ind_core/guides/recovery.md).

## Test and migrate

```sh
cd apps/sub_ind
mix deps.get --check-locked
mix test --warnings-as-errors
```

Native conformance, immutable installation, local carrier and placement tests
live here. Slow, measurement and network gates are explicit. `mix qualify` at
the workspace root selects the supported host matrix. A restricted Windows
pass cannot establish unrestricted Independent placement.

Replace implicit-local construction and `route: :local` construction
with `SubInd.Local.client()`, add `:sub_ind` and move namespace bindings
to the provider app. Preserve historical pins and live records. Missing or
unbound provider errors precede admission; artifact errors occur only after
an authorized provider is selected. There is no automatic fallback.

## License

Copyright © 2026 nshkrdotcom. Released under the [MIT License](LICENSE).
