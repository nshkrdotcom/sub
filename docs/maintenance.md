# Native ownership and maintenance

## Supported deployment

Sub is a greenfield, source-built Elixir process supervisor. The public execution
profile is direct, tied to the controller VM. Supported targets are
`x86_64-unknown-linux-gnu` (root-only custody) and `x86_64-pc-windows-msvc` (private
Job custody), with the pinned native and BEAM toolchains. Use a native local
filesystem and a trusted local BEAM. Nested Windows Job restrictions may prevent
launch; do not weaken containment to make a launch succeed.

Private independent execution is an engineering profile, not a public option.
The public attach and detach operations change local owner monitoring, not the
native attachment epoch or VM lifetime. No public independent selection, durable
storage, remote transport, terminal, privileged launch or strong Linux descendant
custody is offered. A root exit is not proof of descendant cleanup or output EOF.

The C5 reference capacity runs used two VMs, 96 ordinary and 16 simultaneous
saturated workloads per profile per host. They are descriptive measurements,
not deployment sizing promises or a latency SLO. Retain direct as the default:
it avoids the separate native authority and attachment overhead where the
controller VM owns the workload. Private independent use requires explicit
engineering qualification and a separate exposure decision.

## Build and qualification

Use the repository's pinned toolchains (`.tool-versions`,
`native/rust-toolchain.toml`). From `apps/sub`, run `mix sub.prereqs`,
`mix deps.get`, and `mix test --warnings-as-errors`. `mix sub.doctor` reports
installed direct capabilities. From `native`, run `cargo fmt --all --check`,
`cargo clippy --locked --all-targets -- -D warnings`, and `cargo test --locked`.
Keep one writer per private persistent native build cache, and separate Mix
build outputs by project and environment.

The `integration/port_only` consumer is a path dependency of the current source
and exercises the public direct API. See its README for local tests and assembly
of a production OTP release. The reference release configuration stages only
the current verified helper and manifest, replaces the fresh assembled copy of
Sub's priv directory with those files, and verifies the result. It never cleans
historical build files or overwrites a previous release. Use a new private
release output for each assembly, including repeated builds with warm caches.
A failed or incomplete assembly is not a deployment artifact. The build-time
steps in `apps/sub/scripts/release.exs` are required for this supported reference
release; an arbitrary Mix release without them is not qualified. Run the release from outside the checkout using its
own ERTS and verified native bytes. The build requires the pinned tools; the
assembled runtime requires neither Mix nor Rust. Qualification must use real
native hosts; WSL is the Linux reference environment, not a Windows substitute.

On Windows use `scripts/dev.ps1` with the approved development certificate and
existing private signed cache. The compiler wrapper signs emitted PE files;
Mix verifies the signature before installing the final bytes. Do not disable
policy or mutate installed executables. Native source-build manifest identity
includes schema 1, package version, provenance, target, protocol major, exact
size and SHA-256. The Windows reference qualification requires the approved
signed development session; the existing unsigned source-build mode remains
available for CI. Linux accepts only source provenance. The installer records
the actual signing mode; runtime checks the target-specific provenance.
Manifest and executable reads are bounded. The matching manifest is a
consistency check within the trusted local installation, not an independent
signature authority. Windows development signatures are not public distribution
signatures. Public publication and
trusted distribution signing require separate approval and evidence; no public
package or precompiled installation is qualified by the local source build.

The lookup identity regression includes deterministic registry boundary tests
and live direct/independent collision tests. To enable the live cases, set
`SUB_LOOKUP_TEST_ROOT` to a new, absolute directory on the native filesystem
with owner-only access (0700 on Linux; owner and SYSTEM only, with inheritable
ACEs, on Windows). Use a short path and the signed test fixture on Windows.
Without this explicit test-only prerequisite, the live cases are skipped; the
registry and namespace-generation tests still run. Do not use a real session
namespace as test data. The private profile is not a public API.

## Custody and failure boundaries

Direct owners and private independent owners retain native process authority.
A bridge or controller cannot launch a replacement workload during attachment.
The BEAM actor handles correlation, local ownership and bounded request slots.
An accepted request is not proof that its side effect completed. A missing
receipt is not permission to resend an operation or release uncertain custody.

Native independent execution retains stream data in bounded local RAM; local
bootstrap metadata is not durable session storage. It has finite preparation,
workload and final retention limits; an exact anchor identifies the original
owner and operation. Only the verified current installed helper may prepare or attach. A different
anchor digest is a terminal `build_mismatch` at `recover` with retry `never` and
the original session, operation, namespace and incarnation identities. No native
helper or endpoint is invoked on that mismatch. The original owner enforces
its existing deadlines. There is no historical executable registration or
fallback; leftover build files are inert. Do not substitute a different binary,
extend retention on attachment, or infer cleanup from a connection failure. Native admission and BEAM-local admission are
separate. Preserve uncertain custody instead of deleting evidence or respawning.

A native prepare may return a bounded `prepare_refusal` receipt with schema 1,
stage `bootstrap`, effect `not_reserved_by_attempt`, a fixed reason and the
exact requested anchor. A complete, successful command receipt is required;
the BEAM validates its full anchor and maps only known reasons. `guard_busy`
maps to `namespace_busy`, and `record_limit` or `resource_limit` to
`quota_exceeded`; retry `safe` means retry of the same intent only, not proof
that an earlier attempt had no effect. `identity_exists` and
`metadata_unverifiable` require reconciliation (`session_exists` and
`namespace_unverifiable` respectively). Incomplete or mismatched receipts,
unknown reasons, generic exit errors and uncertain post-reservation publication
or launch remain `outcome_unknown`. No stderr interpretation or implicit
retry is used. A terminal artifact mismatch remains distinct. This receipt
change does not retire completed identities or remove the current record cap.

The repository tests and numbered C5 evidence describe the actual exercised
failure boundaries, repeated pressure trials, native peer and process witnesses,
and resource measurements. In particular, a positively witnessed unread response
does not by itself demonstrate a pending kernel write. Do not represent a gate
as independently accepted without the independent review.
