# Native ownership and maintenance

## Supported deployment

Use the source workspace. Clean and repeated consumer release checks cover
the path dependency under integration/port_only. The native workspace and pins
live outside apps/sub. An unpacked Hex source archive and precompiled release
artifacts have no qualified assembly path yet.


Sub is a greenfield, source-built Elixir process supervisor. The public execution
profile is direct, tied to the controller VM. Supported targets are
`x86_64-unknown-linux-gnu` (default root or opt-in process group) and `x86_64-pc-windows-msvc` (private
Job custody), with the pinned native and BEAM toolchains. Use a native local
filesystem and a trusted local BEAM. Nested Windows Job restrictions may prevent
launch; do not weaken containment to make a launch succeed. Windows pipe-mode
roots launch detached from the console, with the same explicit standard handles
and private Job. This prevents implicit allocation of a console at launch; it
does not prohibit an application from creating its own windows or consoles.

Private independent execution is an engineering profile. The launcher waits
on a private pipe for endpoint publication, then verifies the original child,
record, lifetime lock and OS identity. Loss of the launcher leaves the owner
independent. Sealing START records the selected containment before acquisition.
The public attach and detach operations change local owner monitoring, not the
native attachment epoch or VM lifetime. No public independent selection, durable
storage, remote transport, terminal, privileged launch or strong Linux descendant
custody is offered. A root exit is not proof of descendant cleanup or output EOF.

Linux group sessions use PIDFD_SIGNAL_PROCESS_GROUP and a per-session
subreaper. The guardian holds the original leader pidfd across reaping.
Group force and signal-zero probes use that identity. Root exit and group
absence are both necessary for confirmed cleanup. A member leaving the
group escapes this policy. Guardian death protects the root via PDEATHSIG
but cannot guarantee group cleanup. Keep conflicting work fenced if the
guardian is lost or cleanup is unconfirmed. Unsupported kernels must refuse
group launch. A Job or process group is not an application readiness test.

The C5 reference capacity runs used two VMs, 96 ordinary and 16 simultaneous
saturated workloads per profile per host. They are descriptive measurements,
not deployment sizing promises or a latency SLO. Retain direct as the default:
it avoids the separate native authority and attachment overhead where the
controller VM owns the workload. Private independent use requires explicit
engineering qualification and a separate exposure decision.

## Build and qualification

Use the repository's pinned toolchains (`.tool-versions`,
`native/rust-toolchain.toml`). From `apps/sub`, run `mix sub.prereqs`,
`mix deps.get`, `mix format --check-formatted` and
`mix test --warnings-as-errors`. `mix sub.doctor` reports
installed direct capabilities. From `native`, run `cargo fmt --all --check`,
`cargo clippy --locked --all-targets -- -D warnings`, and `cargo test --locked`.
The [CI workflow](../.github/workflows/native-port.yml) lists the release
build and BEAM, wire, startup and placement commands. In signed Windows
sessions use the release binaries under `$env:CARGO_TARGET_DIR`.
Keep one writer per private persistent native build cache, and separate Mix
build outputs by project and environment.

The `integration/port_only` consumer depends on `apps/sub` by path and exercises
the public direct API. Its repository-owned `qualify.exs` command
runs the consumer tests, fresh production OTP release assembly, release smoke,
and exact external VM-death/direct-root exit witnesses. See its README for the
native fixture prerequisite and signed Windows invocation. Both CI hosts run
this command, including restricted Windows: direct custody does not require
independent placement. The release-hold workload ignores stdin and cannot pass
from EOF or its finite fallback deadline. The reference release
configuration stages only the current verified helper and manifest, replaces
the fresh assembled copy of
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

All ExUnit cases run asynchronously. Cases that suspend supervision, restart
the namespace or alter installed artifacts use a private peer VM and a copy of
the verified installation. Linux Rust namespace tests run concurrently in
separate processes so an unrelated fork cannot inherit a live file lock.
Use protocol events, process monitors and native file notifications to wait
for changes. Check the resulting state or exact process identity after wakeup.
A timeout bounds the observation and cannot stand in for positive evidence.

The test-only startup fixture creates fresh private directories for live lookup,
admission and artifact tests. Rust tests use the same directory creation code.
Linux uses mode 0700 under /tmp to bound socket paths. Windows uses an
inheritable user/SYSTEM DACL on a local drive. Setup failures fail the test.
A failed suite preserves its private directories for custody investigation.
Never upload those directories or point tests at operator session data.
The independent profile remains private.

Native placement and ExUnit conformance enforce `SUB_TEST_PLACEMENT_POLICY`.
The default `require-independent` requires an execution host that allows
independent-owner placement outside enclosing Windows Jobs and makes the live
independent suite eligible (`scope=windows-live-eligible` or
`scope=linux-reference`). Hosted Windows CI sets `allow-restricted`, which
permits only a positively probed ambient Windows Job restriction
(`scope=windows-restricted`): it runs direct, pure, pre-reservation and
restricted-placement refusal assertions while excluding live-independent
survival cases. Probe, setup or cleanup errors fail under both policies, and
forcing a live-tagged case onto a restricted host fails its setup prerequisite
before creating a reservation. Placement scope lines report host eligibility,
not completed qualification: targeted or filtered runs never establish full
coverage. Full Windows qualification requires the unfiltered native trials,
unfiltered `mix test --warnings-as-errors`, and signed consumer/release
qualification (`integration/port_only/qualify.exs`) under `require-independent`
on an unrestricted Windows reference host.
Diagnostic logs report placement scope without exposing credentials or private
namespace contents.

## Custody and failure boundaries

Direct owners and private independent owners retain native process authority.
A bridge or controller cannot launch a replacement workload during attachment.
The BEAM actor handles correlation, local ownership and bounded request slots.
An accepted request is not proof that its side effect completed. A missing
receipt is not permission to resend START or invent a write offset, or release
uncertain custody. The state-request reconciliation contract below is distinct.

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
separate. A VM has at most 64 independent local actor/worker records, not 64
native reservations. A local credit returns only after both actor and worker
DOWN have been observed. If the namespace loses its local map with a nonzero
persistent count, it rejects new local independent clients with
`namespace_unverifiable` at `attach`, retry `never`, for the rest of that VM.
Even observed later worker exit cannot reconstruct the lost ledger. This is an
intentional availability cost, not a native cleanup receipt. The separate
direct ledger is not poisoned by independent debt. Recover live independent
owners by exact anchor in a fresh VM; never clear a poisoned count or launch a
replacement workload to bypass it. Preserve uncertain custody instead of
deleting evidence or respawning.

The private local retirement grace is 2000 ms after startup and admitted
requests have settled, with no in-flight native operation, and either no
connection or neither a local owner nor a subscriber. A parked request
prevents retirement until its caller leaves or the request resolves. A stale
disconnected client does not remain resident merely because a subscriber or
owner is alive. Reconnect cancels an obsolete idle timer; its token cannot
retire a newly attached client. These are VM-local rules, not bounds on native
custody, settlement, or time spent in a stalled VM.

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

Private planning accepts only the workload specification, not a local owner,
owner-death policy, transport selection or request timeout. Local ownership is
adopted from the connection or reconnection caller; private owner death detaches.
The reservation records the platform default until START seals the verified
specification. Sealing publishes the requested containment in the same record
transition. The record alone cannot establish that launch succeeded.
A plan and its recovery anchor do not carry a BEAM PID. Private prepare,
connect, reconnect, START and START reconciliation accept only an optional
`timeout` keyword (1 through 60,000 ms). Unknown or duplicate keywords are
rejected as `invalid_spec` at validation before native or local session effects.
Direct spawn keeps its owner, owner-death, transport and timeout options, but
duplicate spawn keywords are invalid rather than silently selecting one value.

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

### Mutation identity and reconciliation

Only START and ordered WRITE carry 128-bit operation IDs. START binds its
original admitted spec digest for the incarnation; reconcile private START with
`reconcile_start`, never a replacement launch. A WRITE ID binds offset, length
and payload digest within the retained 4096-record history. It cannot reuse the
START ID. An exact retained repeat returns its current receipt; a conflicting
retained ID is refused. A write at an old accepted offset is refused even after
history eviction; the ID is not a permanent deduplication ledger. Do not reuse
an evicted ID at a fresh offset. Reconcile retained writes through
`Sub.write_status/2` or `Sub.await_write/3`. Kernel write progress does not
establish application consumption or exactly-once application effects.

CLOSE_STDIN, CANCEL and KILL are monotonic state requests in both profiles. No
operation ID is accepted or generated for them. CLOSE_STDIN has an empty wire
map and queues the existing ordered barrier; its receipt and authoritative
status distinguish `stdin_close_requested` from `stdin_closed`. Closing can be
accepted while a write is pending. Cancellation or natural exit can close stdin
without a CLOSE request. The status fields are not per-caller attribution.
CANCEL and KILL carry containment scope only (the internal owner-death CANCEL
may identify its reason). The accepted `control_request` rank is none, cancel,
kill; repeating a request or requesting a lower rank does not issue a fresh
signal or restart grace. Explicit KILL may escalate CANCEL, without resetting
its cleanup budget or first termination reason. Observe completion through root
and cleanup/final facts, not the accepted request rank. A pre-START abort or
failed launch still requires the applicable negative receipt and native custody
evidence; request acceptance never establishes no-effect settlement.

On a missing state-request reply, obtain an authoritative snapshot on the
original attachment or exact-anchor recovery. A matching desired state is
sufficient even without per-caller attribution. If still necessary, repeat the
same state request; do not turn retrying CANCEL into KILL. A local timeout
remains distinct from transport loss and from the effect. A caller deadline
bounds its wait, not an already-sent correlated exchange. The executor owns a
separate 5000 ms exchange deadline; the stop-only admission slot prioritizes
queued control but does not preempt that exchange. A queued CANCEL can expire
before dispatch (retry safe); a remaining request can encounter a disconnected
transport and require reconciliation. Do not promise a 500 ms cancellation
bound behind a stalled exchange or cancel accepted writes on caller abandonment.
For an independent session, recover the exact anchor and observe native state
before repeating control. Native request-failure telemetry reports the actual
adapter (`port` or `socket`), wire operation, lifetime, error stage and outcome;
it contains no payload, credential, endpoint or raw native error details.
Stale snapshots do not establish acceptance. Obsolete token-bearing state requests are explicitly
rejected; there is no dual wire contract. Final results remain immutable.
