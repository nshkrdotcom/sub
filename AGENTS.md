# Sub Workspace Guide

- Workspace structure: root Blitz `mix.exs` orchestrating `core/{sub_core,sub_host,sub_agent,sub_ind_core}`, single public app `apps/sub`, and `integration/combined`.
- Qualification-only release consumers live in `integration/{local_consumer,remote_only}`.
- Top-level `assets/` holds all four SVG logo variants (`sub.svg`, `sub-independent.svg`, `sub-remote.svg`, `sub-independent-remote.svg`).
- Native workspace under `native/` has 8 Rust crates; guardian owns custody/facts, product sessions own optional managed engines. Both products default to `managed`; `--no-default-features` must exclude sub-interaction. Verify strict production feature closures (`subd` excludes `sub-independent`/TLS; `subd_ind` excludes `sub-native`/TLS).
- Remote-only consumers disable native builds via `config :sub, native: :none`.
- The five public/support packages pin internal dependencies to the exact package version. Development uses sibling paths automatically. Detached packages use versioned dependencies and approved prebuilt helpers by default.
- All ExUnit suites must stay `async: true` with strict `:boundary` checks and zero sleeps/polling.
- Routine gate: `mix ci` and `mix qualify --routine`. Full gate: `mix qualify --package-artifacts ABS_ARTIFACTS --package-results ABS_RESULTS`, using the actual thirteen-graph result from the source-inaccessible artifact worker. On Windows, run inside `scripts/dev.ps1`.
- Use fresh isolated qualification roots. Retain failed builds until the host confirms cleanup.
