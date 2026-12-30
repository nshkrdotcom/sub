# Sub Workspace Guide

- Workspace structure: root Blitz `mix.exs` orchestrating `core/{sub_core,sub_host,sub_agent,sub_ind_core}`, single public app `apps/sub`, and `integration/combined`.
- Qualification-only release consumers live in `integration/{local_consumer,remote_only}`.
- Top-level `assets/` holds all four SVG logo variants (`sub.svg`, `sub-independent.svg`, `sub-remote.svg`, `sub-independent-remote.svg`).
- Native workspace under `native/` has 8 Rust crates with strict production feature closures (`subd` excludes `sub-independent`/TLS; `subd_ind` excludes `sub-native`/TLS).
- Remote-only consumers disable native builds via `config :sub, native: false` or `SUB_NATIVE_MODE=none`.
- All ExUnit suites must stay `async: true` with strict `:boundary` checks and zero sleeps/polling.
- Routine gate: `mix ci` and `mix qualify --routine`. Full gate: `mix qualify`. On Windows, run inside `scripts/dev.ps1`.
