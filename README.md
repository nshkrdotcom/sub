<p align="center">
  <img src="assets/sub.svg" width="200" height="200" alt="Sub" />
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" alt="GitHub repository" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-64748b" alt="MIT License" /></a>
</p>

# Sub

## Unreleased foundation source

This checkout contains an incomplete foundation revision. Its `0.2.0` package
versions reserve the coordinated source boundary; they do not identify a usable
or qualified release. Agent2 has physically separate control/data services and
the Remote Direct public lifecycle is implemented in source. Remaining work
includes complete acquisition, protected-progress, takeover, loss/uncertainty,
saturation and native-target causal owners and their cross-repository joins.
The Q09 bootstrap/inheritance owners and Q05/Q32 composition-refusal owners are
authored; their native and BEAM execution has not been qualified. Do not deploy
or publish this source as a completed release.

The product guides below include inherited baseline behavior and require final
reconciliation with the completed implementation. See
[foundation source status](docs/foundation.md#source-status) for the concrete
repository-owned gaps and the distinction between source work and host execution.

Contained local and remote subprocess execution for Elixir with Direct (VM-bound) and Independent (crash-surviving) custody.

Add `{:sub, path: "../sub/apps/sub"}` to a sibling Mix project. Keep the checkout intact so Mix can resolve the cores and native build inputs. See [all four modes in one VM](examples/README.md).

## Workspace layout


Sub is a Blitz Elixir workspace organized into one public application (`apps/sub`) built on four internal core packages (`core/*`) and eight private Rust crates (`native/`):

- **`apps/sub`** (`:sub`) — Single public application providing all four execution modes:
  - `Sub` — Local Direct custody (`subd`)
  - `SubInd.Local` — Local Independent custody (`subd_ind`, via `SubInd`)
  - `SubRemote` — Remote Direct custody over OTP `:ssl` (`SubAgent`)
  - `SubIndRemote` — Remote Independent custody over OTP `:ssl` (`SubAgent` + `SubInd`)
- **`core/sub_core`** (`:sub_core`) — Pure wire codec, exchange, delivery, observation, and shared contracts
- **`core/sub_host`** (`:sub_host`) — Native artifact verification (`priv/installed-subd.json`, `priv/installed-subd_ind.json`) and host identity
- **`core/sub_agent`** (`:sub_agent`) — OTP `:ssl` authenticated remote route client and transport
- **`core/sub_ind_core`** (`:sub_ind_core`) — BEAM-only Independent controller (`SubInd`)
- **`assets/`** — All four logo variants (`sub.svg`, `sub-independent.svg`, `sub-remote.svg`, `sub-independent-remote.svg`)
- **`native/`** — Eight Rust crates (`sub-core`, `sub-custody`, `sub-interaction`, `sub-wire`, `sub-guardian`, `sub-native`, `sub-independent`, `sub-agent`)

## Zero-Rust remote-only builds

By default, `:sub` builds and installs verified `subd` and `subd_ind` native helpers under `priv/native/`. Controllers that only talk to remote agents (`SubRemote` / `SubIndRemote`) can opt out of Rust compilation and native artifact bundling:

```elixir
config :sub, native: :none
```

Or set `SUB_NATIVE_MODE=none` in the build environment.

## Guides & docs

- [Getting started (Direct)](apps/sub/guides/getting-started.md)
- [Direct sessions](apps/sub/guides/sessions.md)
- [Local Independent custody](apps/sub/guides/independent.md)
- [Independent recovery](core/sub_ind_core/guides/recovery.md)
- [Remote agent](apps/sub/guides/remote-agent.md)
- [Windows networking](apps/sub/guides/windows-networking.md)
- [Foundation boundaries](docs/foundation.md)
- [Operator & maintenance guide](docs/maintenance.md)
- [Finite foundation qualification](docs/foundation-qualification.md)

## Commands

Native source builds, signing and qualification require the actual Python 3.13
image selected by `SUB_QUALIFICATION_PYTHON`; qualification also selects the
actual Cargo executable with `SUB_QUALIFICATION_CARGO`. Build commands retain
their original Linux subreaper or Windows Job scope through actual retirement,
with separately bounded stdout/stderr and pinned nested receipts. They retain
fresh build/evidence directories; see the
[qualification procedure](docs/maintenance.md#qualification) for the artifact
worker inputs and original-resource cleanup requirements.

```sh
mix setup
mix ci
mix qualify --routine
mix qualify --package-artifacts ABS_ARTIFACTS --package-results ABS_RESULTS
```

## License

Copyright © 2026 nshkrdotcom. Released under the [MIT License](LICENSE).
