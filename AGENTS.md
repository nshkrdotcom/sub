# Sub workspace

Sub has no published Hex release. The checkout uses `0.1.0`.

## Evidence and change boundaries

- For an unresolved failure, distinguish **Proven**, **Hypotheses** and **Unknown**. Cite the relevant log values and source locations. Give each hypothesis a distinguishing observation. Never promise a fix or reproducible failure in advance. A passing rerun cannot establish the cause.
- If evidence is missing, preserve the failing operation and its last confirmed progress before changing behavior. Bound diagnostics and exclude credentials, payloads and user state. Distinguish a forced failure from a reproduction of the original incident.
- Preserve timeouts, retries, workload and assertions during diagnosis. Never hide a failure with a sleep, skip or weaker check. Budget changes require measurements and explicit user approval. Use barriers for ordering. Keep throughput measurements separately tagged and outside default tests.
- Respect read-only and no-test requests. Group related changes and run only relevant, authorized checks. Wait for completion without polling. Leave GitHub CI to the user.
- Require explicit approval for version, changelog, release status and policy changes. Check tags and the relevant package registry first. Keep package versions independent of architecture names, protocol versions and breaking rewrites. Never infer publication from a manifest.
- Commit, amend, tag, push or publish only when explicitly authorized for the changes in question. On a stop or handoff, issue no further commands. Report the last observed state and identify anything unverified.
- Lead documentation with the user's task. Keep version banners and CI summaries out of introductions. Describe proposals conditionally. Avoid em dashes, en dashes and lists of bold labels followed by colons.

## Active scope

Read the [whole-system working method](../docs/snake-v2-architecture/working-method.md) before work and on resumption.

- Workspace structure: root Blitz `mix.exs` orchestrating `core/{sub_core,sub_host,sub_agent,sub_ind_core}`, single public app `apps/sub`, and `integration/combined`.
- Qualification-only release consumers live in `integration/{local_consumer,remote_only}`.
- Top-level `assets/` holds all four SVG logo variants (`sub.svg`, `sub-independent.svg`, `sub-remote.svg`, `sub-independent-remote.svg`).
- Native workspace under `native/` has 8 Rust crates; guardian owns custody/facts, product sessions own optional managed engines. Both products default to `managed`; `--no-default-features` must exclude sub-interaction. Verify strict production feature closures (`subd` excludes `sub-independent`/TLS; `subd_ind` excludes `sub-native`/TLS).
- Remote-only consumers disable native builds via `config :sub, native: :none`.
- The five public/support packages pin internal dependencies to the exact package version. Development uses sibling paths automatically. Detached packages use versioned dependencies and approved prebuilt helpers by default.
- All ExUnit suites must stay `async: true` with strict `:boundary` checks and zero sleeps/polling.
- Routine gate: `mix ci` and `mix qualify --routine`. Full gate: `mix qualify --package-artifacts ABS_ARTIFACTS --package-results ABS_RESULTS`, using the actual thirteen-graph result from the source-inaccessible artifact worker. On Windows, run inside `scripts/dev.ps1`.
- Use fresh isolated qualification roots. Retain failed builds until the host confirms cleanup.
