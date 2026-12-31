# Sub Workspace Guide

- Workspace structure: root Blitz `mix.exs` orchestrating `core/{sub_core,sub_host,sub_agent,sub_ind_core}`, single public app `apps/sub`, and `integration/combined`.
- Qualification-only release consumers live in `integration/{local_consumer,remote_only}`.
- Top-level `assets/` holds all four SVG logo variants (`sub.svg`, `sub-independent.svg`, `sub-remote.svg`, `sub-independent-remote.svg`).
- Native workspace under `native/` has 8 Rust crates; guardian owns custody/facts, product sessions own optional managed engines. Both products default to `managed`; `--no-default-features` must exclude sub-interaction. Verify strict production feature closures (`subd` excludes `sub-independent`/TLS; `subd_ind` excludes `sub-native`/TLS).
- Remote-only consumers disable native builds via `config :sub, native: :none` or `SUB_NATIVE_MODE=none`.
- The five public/support packages use exact 0.2.0 pins. Development sibling paths require explicit `SUB_DEPENDENCIES=checkout`; package consumers use `packages` or no override.
- All ExUnit suites must stay `async: true` with strict `:boundary` checks and zero sleeps/polling.
- Routine gate: `mix ci` and `mix qualify --routine`. Full gate: `mix qualify --package-artifacts ABS_ARTIFACTS --package-results ABS_RESULTS`, using the actual thirteen-graph result from the source-inaccessible artifact worker. On Windows, run inside `scripts/dev.ps1`.
- Qualification selects actual executable files through `SUB_QUALIFICATION_PYTHON` and `SUB_QUALIFICATION_CARGO`, and retains command receipts plus fresh consumer build roots under `SUB_QUALIFICATION_OUTPUT` (or a printed fresh temporary root). Do not remove retained failed-command trees or old consumer builds as cleanup evidence.
