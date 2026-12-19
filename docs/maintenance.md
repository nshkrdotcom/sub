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

### Private native namespace generation lifecycle

Provision one stable private namespace directory on the local filesystem as
before. Do not rename or delete it, its generation fence or its admission lock
while any previously issued anchor can exist. The private `plan_independent/6`
operation takes path, executable, arguments, options, operation ID and claim
budget. It obtains the current verified helper's native generation and uses
that 128-bit value as the private handle's incarnation. It may initialize an
empty never-issued namespace but does not reserve or START a workload. The
caller must persist the complete returned anchor before preparing. A plan is
admissible only during that generation; a session ID can be reserved at most
once in it. Public direct handles and selection are unchanged.

At most 256 records, 32 resident reservations and 2 GiB of retained-byte
reservation are admitted in a generation. To continue beyond the record
ceiling, the private controller explicitly calls
`Sub.Runtime.retire_independent_namespace(path, incarnation)`. There is no
automatic rotation, time-based retirement or fresh pathname workaround. Under
the native admission guard, the operation reclaims only positively pre-effect
vacant PREPARED records, verifies the complete bounded census, and requires
all records to be terminal and all lifetime locks vacant. RESERVED and SEALED
debt, ambiguous publication, locked terminal records and unverifiable metadata
block retirement. A final snapshot is not itself a settlement receipt.

A successful retirement first atomically publishes the successor incarnation
and exact terminal directory inventory in a private, bounded generation file
(maximum 16 KiB), then removes only those verified records. New reservations
are blocked until cleanup is complete. A process interruption before fence
publication cannot authorize deletion; an interrupted cleanup can be resumed
by repeating retirement with the original incarnation. It cannot admit an old
anchor even when the detailed record is gone. After completed retirement, a
repeat of the old request returns `generation_retired`; query the generation
through a new plan to observe the current identity. If retirement remains
pending, planning returns `generation_retiring` and the original retirement
request must be reconciled. An exact stale anchor is rejected terminally before
reserve, claim or private resolve. The next plan has a distinct full handle
even if a session ID is reused. Existing VM-local actor/worker credits and
handle conflict rules still apply independently of native retirement.

The fence is initialized with a random 128-bit incarnation and advances with
checked, non-wrapping increments. It binds the current helper digest; schema-2
records, missing fences in nonempty namespaces and other-build fences are not
imported or cleared. A fresh build is not permission to retire previous-build
state. Same-principal tampering, filesystem loss/rollback, host reboot recovery
and power-loss durability remain outside the supported process-loss contract.
An incomplete or corrupt state fails closed and can require operator custody
reconciliation. The bounded lifecycle does not promise indefinite progress
while debt remains or automatic retirement with live owners. The private
controller must schedule positive quiescence before a full generation can
retire, and must not use a new generation to retry an uncertain old intent.
