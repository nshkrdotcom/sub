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

Independent execution requires a provisioned installation. The launcher waits
on a private pipe for endpoint publication, then verifies the original child,
record, lifetime lock and OS identity. Loss of the launcher leaves the owner
independent. Sealing START records the selected containment before acquisition.
The public attach and detach operations change local owner monitoring, not the
native attachment epoch or VM lifetime. No durable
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
controller VM owns the workload. Use Independent only with a configured private namespace and verified helper.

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
Independent custody is local to one host.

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
Set SUB_TEST_EVIDENCE=1 during qualification to include placement, live
build identities and recovery details. Ordinary passing tests keep the
ExUnit progress display. Child failures include their output. Each destructive
case starts fresh VMs from the same compiled test support and installed app.
The supervisor, registry and ledger failures run independently. The ledger
case includes all three attachment states. The other two target a blocked
client. The pressure trials cover recovery before and after two rotations.
Suite cleanup waits for namespace lifetime locks in one native invocation
before removing copied installations. On Windows it also waits for the
matching owner process to release the executable.

Each helper selection verifies the installed file in bounded chunks.
Planning reuses its exact encoded START bytes. Preparation remains a separate
operation after durable anchor storage. On Windows the relay sends the
verified record as a bounded first packet, then forwards the authenticated
exchange on the same pipe. Linux resolves once and opens the local socket.

## Custody and failure boundaries

Direct and Independent owners retain native process authority.
A bridge or controller cannot launch a replacement workload during attachment.
The BEAM actor handles correlation, local ownership and bounded request slots.
An accepted request is not proof that its side effect completed. A missing
receipt is not permission to resend START or invent a write offset, or release
uncertain custody. The state-request reconciliation contract below is distinct.

Independent execution retains streams in bounded RAM. Use at most 256
trusted namespace bindings with unique IDs and canonical private paths.
Provision an empty private directory named by the lowercase hex ID and a
separate private audit directory for operator recovery. Linux requires
owner-only 0700 directories. Windows requires private ACLs on a local fixed
drive. Never take these paths from a workload.

```elixir
config :sub, :independent_namespaces, [
  %{id: namespace_id, path: namespace_path, priv: application_priv,
    package_version: "0.1.0", sha256: verified_helper_digest,
    mode: :current, audit_dir: private_audit_directory}
]
```

Current bindings use the bundled installation. Verify and pin the digest at
deployment. A changed helper needs a fresh namespace for new work. Mark the
original binding `:retained` and keep the original installation, manifest and
package version available for inspection, takeover, control and retirement.
Never mix writers or start new work through that binding. Account for each
namespace separately. Direct always uses the bundled installation.

Use `Sub.Independent.list/1`, `inspect/2` and `admission/1` for read-only
observations. The generation is the current admission fence. Survivor rows
keep their original incarnation. An observation cannot authorize control.
`resume_maintenance/2` finishes only a published deletion list and works
on retained installations. Full retirement requires positive quiescence.

### Operator recovery after loss of application data

Use `Sub.Independent.reclaim(namespace_id, session_id, incarnation, operation_id: id, reason: reason)`
only as the trusted local principal. Use a fresh 16-byte ID per action and a
non-sensitive reason of 1-256 UTF-8 bytes. The audit store serializes operators
across processes. Flush and atomic publication of intent precede takeover.
Retries must pass the same target, reason and ID. A missing receipt requires
reconciliation. No PID-only cleanup or manual deletion of debt.

A confirmed terminal receipt reports charges at observation time. Final
retention may hold resident credit for 60 seconds, longer than a 30-second
maintenance request. Read admission again for current capacity. Tombstones
occupy record slots until turnover or retirement.

Budget 1,024 entries of 4 KiB each plus a 4 KiB staging file and the lock.
Completed receipts are eligible for pruning after 24 hours. After expiry
reassess the target before acting. Pending intents never expire automatically.
An unavailable or full audit store blocks new operator mutations. Recover the
store before retrying. Never delete an intent to free a slot. Guarantees cover
process interruption. Power loss and filesystem rollback are outside scope.

Native admission and BEAM-local admission are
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

An Independent client retires as soon as the local owner and last
subscriber leave and all calls, parked readers and native operations settle.
A disconnected client with interested parties keeps a 2000 ms reconnect
window. A successful reconnect invalidates the old timer token. Both the
actor and the executor must exit before their slot returns. Native custody
and retention continue independently.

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
retry is used. A terminal artifact mismatch remains distinct.

The repository tests and numbered C5 evidence describe the actual exercised
failure boundaries, repeated pressure trials, native peer and process witnesses,
and resource measurements. In particular, a positively witnessed unread response
does not by itself demonstrate a pending kernel write. Do not represent a gate
as independently accepted without the independent review.

### Private native namespace generation lifecycle

The namespace generation file and each session record use schema 1.
Readers reject any other schema. Provision one stable private namespace
directory on the local filesystem. Keep the directory, generation fence and
admission lock in place while any issued anchor can exist. The public Sub.Independent.plan/4
operation takes namespace ID, executable, arguments and options.
It obtains the current verified helper's native generation and uses
that 128-bit value as the private handle's incarnation. It may initialize an
empty never-issued namespace but does not reserve or START a workload. The
caller must persist the complete returned anchor before preparing. A plan is
admissible only during that generation; a session ID can be reserved at most
once in it. Public direct handles and selection are unchanged.

Independent planning accepts only the workload specification, not a local owner,
owner-death policy, transport selection or request timeout. Local ownership is
adopted from the connection or reconnection caller; private owner death detaches.
The reservation records the platform default until START seals the verified
specification. Sealing publishes the requested containment in the same record
transition. The record alone cannot establish that launch succeeded.
A plan and its recovery anchor do not carry a BEAM PID. Independent prepare,
connect, reconnect, START and START reconciliation accept only an optional
`timeout` keyword (1 through 60,000 ms). Unknown or duplicate keywords are
rejected as `invalid_spec` at validation before native or local session effects.
Direct spawn keeps its owner, owner-death, transport and timeout options, but
duplicate spawn keywords are invalid rather than silently selecting one value.

### Record turnover and retirement

All incarnations together share 256 records, 32 resident reservations and
2 GiB of retained-byte reservations. Only planning checks for turnover.
At the ceiling the native admission guard protects a full census. Vacant
PREPARED entries can settle as never started. Only vacant terminal records
are removable. RESERVED and SEALED debt and locked records stay charged.
A failed prepare or START never rotates the namespace.

Publish the checked successor incarnation and two sorted inventories before
deletion. Each slot stores a 32-character session ID and the 64-character digest
of the complete immutable anchor. Two arrays share 256 slots at 104 bytes each
including separators. With 256 bytes for the envelope the generation limit is
26,880 bytes. Records remain limited to 4096 bytes. New reservations require the
current incarnation. Survivors retain their original anchor and lifetime lock.

After interruption the next planner resumes only the published deletion list.
Admissions wait while deletion is pending. Exact survivors can attach and
settle. Unknown entries, changed identities and missing survivors fail closed.
Explicit `Sub.Independent.retire_namespace(namespace_id, incarnation)` requires
positive quiescence. Resume interrupted full retirement with its original
incarnation. Keep the guard and fence in place. Same-principal tampering, disk
rollback, owner loss, host reboot and power-loss durability are outside scope.

### Mutation identity and reconciliation

On the session protocol, START and ordered WRITE carry 128-bit operation IDs.
START binds its original admitted spec digest for the incarnation. Use
`Sub.Independent.reconcile_start/2` to resolve a lost receipt. A WRITE ID binds offset, length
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
separate 5000 ms exchange deadline. One CANCEL or KILL can follow an ordinary
request before its reply arrives, using the next request ID and the same
epoch. The executor validates both replies in order against the original
exchange deadline. START, implicit-offset discovery, forget and other stops
remain serialized. A stop that might have been sent requires reconciliation
after loss. A queued call that expires before dispatch is safe to retry.
An unresponsive owner or blocked send can still delay acceptance. Never
infer completion from sending a stop or abandon accepted writes on timeout.
For an independent session, recover the exact anchor and observe native state
before repeating control. Native request-failure telemetry reports the actual
adapter (`port` or `socket`), wire operation, lifetime, error stage and outcome;
it contains no payload, credential, endpoint or raw native error details.
Stale snapshots do not establish acceptance. Obsolete token-bearing state requests are explicitly
rejected; there is no dual wire contract. Final results remain immutable.

## Foundation qualification

Run `python check_core.py`, workspace Clippy with warnings denied and
`cargo test --workspace --locked` in native. Rust and ExUnit consume
`native/tests/contracts/sp1.json`. Enable `SUB_TEST_PEER_BUILD=1` for the full
Mix run. The installer verifies two opt-in fixture builds outside release priv.
The live tests recover through both retained digests across VM replacement.
Only the normal helper enters a standalone release. See the
[effects and custody inventory](foundation.md).
