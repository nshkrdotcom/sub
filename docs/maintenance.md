# Native ownership and maintenance

## Supported deployment

This workspace supports source builds on x86-64 Linux GNU and Windows MSVC.
Keep the relative paths of core/sub_core, scripts, native/core, native/platform,
native/rust-toolchain.toml and your chosen app and native crate. Tests additionally
use the repository fixtures and vector corpus. Build each Mix root separately.
The compilers install content-addressed helpers with schema 1 manifests.
Verify the product, target, package version, protocol, size and digest.
Never select helpers by scanning a directory.

Use the release steps in integration/port_only, integration/ind_only or
integration/combined. Build from source with MIX_ENV=prod into a fresh release
path. The assembly steps discard build-cache residue in that new output and
keep one verified executable per product. Retain old installations while
their live owners need them. Run python scripts/qualify_products.py after
fetching the consumer dependencies to verify Independent and combined releases.
See the root README for host policy and distributed tests.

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
config :sub_ind, :independent_namespaces, [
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

Use `SubInd.list/1`, `inspect/2` and `admission/1` for read-only
observations. The generation is the current admission fence. Survivor rows
keep their original incarnation. An observation cannot authorize control.
`resume_maintenance/2` finishes only a published deletion list and works
on retained installations. Full retirement requires positive quiescence.

### Operator recovery after loss of application data

Use `SubInd.reclaim(namespace_id, session_id, incarnation, operation_id: id, reason: reason)`
only as the trusted local principal. Use a fresh 16-byte ID per action and a
non-sensitive reason of 1-256 UTF-8 bytes. The audit store serializes operators
across processes. Flush and atomic publication of intent precede takeover.
Retries must pass the same target, reason and ID. A missing receipt requires
reconciliation. No PID-only cleanup or manual deletion of debt.

A confirmed terminal receipt reports charges at observation time. Final
retention may hold resident credit for 60 seconds, longer than a 30-second
maintenance request. Read admission again for current capacity. Tombstones
occupy record slots until turnover or retirement.

Budget 1,024 entries of up to 4 KiB each in a journal and another full snapshot for replacement, plus the lock. Each snapshot is bounded at 4,195,392 bytes.
Completed receipts are eligible for pruning after 24 hours. After expiry
reassess the target before acting. Pending intents never expire automatically.
An unavailable or full audit store blocks new operator mutations. Recover the
store before retrying. Never delete an intent to free a slot. Guarantees cover
process interruption. Power loss and filesystem rollback are outside scope.

Native admission and BEAM-local admission are
separate. A VM has at most 64 independent local actor/worker records, not 64
native reservations. A local credit returns only after both actor and worker
DOWN have been observed. The ledger lives outside the client restart group. If it loses its local map with a nonzero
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

One guarded schema 1 catalog called generation holds all record rows and turnover inventories. A replacement is flushed before atomic rename. The lifetime lock, credential and IPC endpoint are separate physical resources.
Readers reject any other schema. Provision one stable private namespace
directory on the local filesystem. Keep the directory, generation fence and
admission lock in place while any issued anchor can exist. The public SubInd.plan/4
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
of the complete immutable anchor. The catalog permits 256 rows of up to 4096 bytes and
a total of 1,076,224 bytes. Budget a second copy for replacement.
New reservations require the
current incarnation. Survivors retain their original anchor and lifetime lock.

After interruption the next planner resumes only the published deletion list.
Admissions wait while deletion is pending. Exact survivors can attach and
settle. Unknown entries, changed identities and missing survivors fail closed.
Explicit `SubInd.retire_namespace(namespace_id, incarnation)` requires
positive quiescence. Resume interrupted full retirement with its original
incarnation. Keep the guard and fence in place. Same-principal tampering, disk
rollback, owner loss, host reboot and power-loss durability are outside scope.

### Mutation identity and reconciliation

On the session protocol, START and ordered WRITE carry 128-bit operation IDs.
START binds its original admitted spec digest for the incarnation. Use
`SubInd.reconcile_start/2` to resolve a lost receipt. A WRITE ID binds offset, length
and payload digest within the retained 4096-record history. It cannot reuse the
START ID. An exact retained repeat returns its current receipt; a conflicting
retained ID is refused. A write at an old accepted offset is refused even after
history eviction; the ID is not a permanent deduplication ledger. Do not reuse
an evicted ID at a fresh offset. Reconcile retained writes through
`SubInd.write_status/2` or `SubInd.await_write/3`. Kernel write progress does not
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
