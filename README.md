<p align="center">
  <a href="apps/sub"><img src="assets/sub.svg" width="200" height="200" alt="Sub" /></a>
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img alt="GitHub" src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" /></a>
  <a href="LICENSE"><img alt="MIT License" src="https://img.shields.io/badge/license-MIT-64748b" /></a>
</p>

# sub

Native subprocess ownership for Elixir, with binary streams, explicit containment,
monotonic cancellation, and opt-in recovery across a controller restart.

`sub` is a port-based OTP application backed by the Rust `subd` executable.
The native owner is authoritative for process state, input acceptance, output
retention and cleanup. A default session is tied to the original BEAM; recovery
is a separate, explicitly requested lifetime profile.

## Repository

| Directory | Purpose |
| --- | --- |
| [`apps/sub`](apps/sub) | Independent base Mix project and Hex package |
| [`apps/sub_nif`](apps/sub_nif) | Independent future NIF companion; intentionally inactive |
| [`native`](native) | Shared Rust workspace, executable and platform adapters |
| [`integration/port_only`](integration/port_only) | Independent port-only consumer |
| [`docs`](docs) | Maintainer architecture and operational notes |

There is no root Mix project or umbrella. The base package has no companion
or Rustler dependency. Linux x86-64 GNU and Windows x86-64 MSVC are the initial
native targets. macOS and NIF transport are not implemented. Native execution and
distribution must be qualified on actual target hosts before any production release.

## Development

The supported developer runtime floor is Elixir 1.20 and OTP 29. The checked-in
pins select Elixir 1.20.5, OTP 29.1.2, and Rust 1.98.0 on the native host.

Windows developers whose existing App Control policy requires local Authenticode
signatures can enter the optional signed development environment with
`.\scripts\dev.ps1` (from the repository root). See
[Windows development signing](docs/windows-signing.md) for onboarding,
certificate configuration, ordinary unsigned development, and policy diagnostics.
No Windows policy changes are required by Sub. Local signing is separate from
the protected future public-release/Hex workflow.

From `apps/sub`:

```sh
mix deps.get
mix test
mix format --check-formatted
mix compile --warnings-as-errors
mix docs
```

`mix test` runs a dependency-free prerequisite check before native compilation and
ExUnit. `mix sub.prereqs` runs the same check directly. Missing or invalid native
build prerequisites fail the command rather than excluding tests. The checkout
compiler locates `../../native` relative to the project, never the caller's shell.

From `native`:

```sh
cargo test --workspace --locked
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
```

If a new checkout has no generated lockfile, resolve it with `cargo generate-lockfile`
and commit the genuine lockfile. Commit the independent Mix lockfiles after
`mix deps.get`. Never use fabricated digests or binaries in a release manifest.

For an independent source consumer, run the following from
`integration/port_only` with `SUB_NATIVE_MODE=source` set in the build environment:

```sh
mix deps.get
mix test --warnings-as-errors
```

In the same project, build a production `mix release` with `MIX_ENV=prod` and
`SUB_NATIVE_MODE=source`. Run its `sub_port_consumer` launcher (the `.bat` launcher
on Windows) with `eval 'SubPortConsumer.release_smoke'` to exercise the installed
runtime without Mix. The independent project has its own dependency lock and
build directory. These checks are for local source integration, not a signed
release or compiler-free package acceptance. The consumer also exposes
`release_restart_start/0` and `release_restart_resume/0` for a two-VM recovery
smoke: the first release leaves a live `sort` process, and the next discovers
it automatically in an isolated configured namespace and completes its I/O.
See [the consumer guide](integration/port_only/README.md) for the procedure.

See [the package README](apps/sub/README.md) for usage and [maintainer notes](docs/maintenance.md)
for native design, release staging, and qualification.

## License

MIT - Copyright (c) 2026 nshkrdotcom. See [LICENSE](LICENSE).
