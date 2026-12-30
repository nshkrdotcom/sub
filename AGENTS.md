# Sub Repository Guidelines

- Single Mix package `:sub` at repo root (`mix.exs`).
- Internal architectural boundaries (`SubCore`, `SubCore.Host`, `SubAgent`, `Sub`, `SubInd`, `SubInd.Local`, `SubRemote`, `SubIndRemote`, `Sub.Mix`) are enforced at compile time via `:boundary`.
- Local native binaries (`subd`, `subd_ind`) live under `native/` (8 private Rust crates with independent production feature closures) and install into `priv/installed-subd.json` and `priv/installed-subd_ind.json`.
- Remote-only controllers set `config :sub, native: false` (or `SUB_NATIVE_MODE=none`) to compile and release `:sub` with zero Rust toolchain and zero native binaries.
- All four SVG logo variations live in top-level `assets/`.
- Keep all ExUnit tests `async: true` with deterministic synchronization (no sleeps or flaky polling).
- Run `mix ci` for routine Elixir checks and `mix qualify --routine` / `mix qualify` for full Rust + Elixir + release qualification.
