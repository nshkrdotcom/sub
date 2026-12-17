# Development

The repository has two independent Mix projects and one shared Cargo workspace.
Run base-library development commands in `apps/sub`; run native commands in
`native`. The checked-in version pins select Elixir 1.20.5, OTP 29.1.2, and
Rust 1.98.0. Use each target's native compiler. A WSL checkout and a Windows
checkout should share the same committed revision, not the same build directory.

From `apps/sub`:

```sh
mix sub.prereqs
mix deps.get
mix format --check-formatted
mix test --warnings-as-errors
mix compile --warnings-as-errors
mix docs
```

From `native`:

```sh
cargo fmt --all --check
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
```

Windows contributors whose existing application-control policy requires local
signatures should use the checkout's `scripts/dev.ps1` entrypoint; see the root
`docs/windows-signing.md` for certificate setup and troubleshooting. Ordinary
Windows and Linux builds require no personal signing credentials. This optional
checkout workflow signs build-time executables and DLLs before they execute or
load, and keeps its native build cache separate. It is not a public distribution
signing process and is not used by precompiled package consumers.

Reuse the checked-in lockfiles and local build caches. The ordinary test task
checks prerequisites and builds native fixtures; missing prerequisites fail
rather than skipping coverage. Tests use isolated state directories and explicit
synchronization. Avoid changing the host's global environment from a test.

The independent `integration/port_only` consumer verifies a normal path
dependency, installed helper, and production OTP release without the NIF project.
Set `SUB_NATIVE_MODE=source` for its build, run `mix deps.get` and
`mix test --warnings-as-errors`, then build `mix release` with `MIX_ENV=prod`.
Run the assembled release's launcher with `eval 'SubPortConsumer.release_smoke'`
(the `.bat` launcher on Windows). The consumer must work without Mix at runtime.

For diagnostics, `mix sub.doctor` reports the installed native capabilities.
`mix sub.recover --report --state-dir PATH` inspects recovery evidence without
attaching or reclaiming records. In a source checkout, `scripts/profile.exs`
provides a correctness-checked measurement workload. For example, after tests,
with `MIX_ENV=test`, run:

```sh
mix run --no-compile scripts/profile.exs --iterations 4 --bytes 262144
```

Short measurement batches are not release certification. Package staging and
signed distribution have additional gates and must operate on the exact qualified
artifacts. Do not publish a source checkout directly as a Hex package.
