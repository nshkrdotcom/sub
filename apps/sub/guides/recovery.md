# Recovery

Recoverable sessions reserve a full 64 MiB of logical output storage while live,
independently of a smaller per-session `output: %{bytes: ...}` limit. The default
namespace capacity is 2 GiB, 32 live reservations and 256 records. Completed
records continue to charge verified retained files; unknown records and failed
removals cannot release an unverified reservation.

Configure a namespace at admission:

```elixir
capacity = %{bytes: 128 * 1024 * 1024, max_active: 2, max_records: 8}

Sub.spawn(executable, args,
  lifetime: :recover,
  state_dir: state_dir,
  namespace_capacity: capacity,
  output: %{retention_ms: 3_600_000}
)
```

Use the same `namespace_capacity` on each admission to that directory, or set
`config :sub, recovery_capacity: capacity` in the application configuration.
Omitted capacity fields use the defaults. The native admission helper validates
and persists the policy; changing it is permitted only when both the sessions
and deletion-remnant directories are empty. A conflicting policy returns
`:capacity_conflict`. The logical budget must accommodate the configured number
of full live reservations and cannot exceed 64 MiB times the record limit. The
record limit is at most 1024. The native helper separately accounts for filesystem
allocation overhead and checks available volume space. A nondefault namespace
policy requires a helper that understands the policy envelope; older helpers
must not be used to admit to such a namespace.

`config :sub, direct_capacity: capacity` configures the independent in-memory
admission policy for the current BEAM at application startup. It neither opens
nor modifies recovery directories. Ordinary sessions cannot set a recovery
namespace capacity per spawn.

`output: %{retention_ms: duration}` sets the terminal retention window (default
24 hours, supported range 1 ms to 30 days). The direct helper expires final
in-memory data using its monotonic clock; the local client releases its slot at
local expiry. Recoverable deadlines are native persisted wall-clock evidence.
Expired records are eligible for reclamation on subsequent native admission or discovery only
when the lifetime lock is available and cleanup and retained allocation are
verified. Retention is not a deadline on a running child and does not establish
cleanup. Explicit `Sub.forget/1` remains the supported identity-checked removal
operation.

`Sub.list(state_dir: state_dir, read_only: true)` reports native evidence without
initializing a directory or attaching a controller. It excludes the local
client-only view. Native discovery returns bounded pages with opaque record keys;
the client follows these within one scan timeout, rejecting malformed progress.
A directory listing is not an atomic snapshot across concurrent admissions or
removals. Quarantine and deletion-remnant evidence is included as uncertainty,
without revealing the raw name of an invalid record or a bootstrap secret. The
read-only Mix recovery report and doctor use this inspection path. Preserve
uncertain records for operator investigation; never remove them on the basis of
age or a diagnostic process ID.

With `config :sub, state_dir: directory`, the runtime starts recovery discovery
asynchronously after supervision is available. It never launches a stored command
or requests takeover. The startup scan has a 30-second budget, at most eight
concurrent reconciliation tasks per scan, and exponential retry delays from
100 ms to 5 seconds for transient failures. Direct work remains independent of
recovery storage. Existing authenticated local controllers are observed without
changing their owner. If a departing controller is still attached, startup
retries observation within the same bounded budget without taking over. An
active external controller retains its authority. Explicit `Sub.recover/1`
permits `takeover: true`.

`Sub.detach/1` releases the local owner and relay, not the workload. The guardian
may still be observing the old connection's EOF when the caller immediately
reattaches. A locally detached actor retries an explicitly rejected, safe
non-takeover handshake for up to one second within the caller's deadline. A
fresh recovery actor reports an occupied controller as busy without that local
grace period. Neither path silently requests takeover or replays an operation.

Discovery also performs native expiry maintenance. A record is reclaimable only
with the namespace admission lock and its lifetime lock, verified terminal cleanup,
valid retention evidence, and verified retained allocation. Locked, unknown and
quarantined records remain conservatively charged. Failed removals are never
reported as reclaimed. `Sub.recover(state_dir: directory, read_only: true)` returns
namespace diagnostics and evidence without changing attachments or reclaiming data.
Diagnostics include capacity, logical and physical charges, lock and quarantine
counts, temporary publication evidence, expiry/reclamation counts and available
volume space. Check `scan_complete` and `accounting_complete` before interpreting
charges; an incomplete report is not admission authorization. Inspection remains
bounded and non-atomic across multiple pages. `mix sub.recover --report` and
`mix sub.doctor` use this read-only path without starting the recovery coordinator.

If a running receipt cannot be durably published after native creation, spawn
returns `:outcome_unknown` rather than attempting to launch the command again.
The guardian continues enforcing process and output limits and retries its
receipt. `Sub.status/1` exposes `durability_pending?` when publication is pending;
a native recovery report can show `persistence_failure` with live evidence.
A prepared guardian that definitively has not accepted START publishes no-start
terminal evidence on controller disconnect or after 60 seconds without START.

A new native record contains boot evidence when the platform provides it. A
validated unlocked nonterminal record with differing boot evidence reports the
`host_restarted` reason, without claiming cleanup or authorizing a new launch.
Older records without that evidence retain their conservative classifications.
A live guardian's authenticated observations take precedence over boot evidence.

`Sub.stats/1` includes sampled native queue and output counters. Connected live
clients sample these at most once per second when their command queue permits,
without reconnecting solely for telemetry. The `[:sub, :input, :queue]`,
`[:sub, :output, :queue]`, `[:sub, :spool, :pressure]`, and
`[:sub, :manifest, :publish]` events contain allowlisted numeric observations and
fixed metadata, not payloads, secrets, paths or session identifiers. Counters are
cumulative per helper; credit counts describe requested bytes, delivery counts
frames produced, and acknowledgements describe native acknowledged cursors.
`metrics_scope` distinguishes a live guardian from a retained reader. Barrier
counts, failures and duration in nanoseconds are sampled, not transactional
snapshots. Final results preserve the guardian input and output sample taken
before final manifest publication; that immutable record cannot include timing
of its own successful publication. Subsequent retained reads or ACKs do not
rewrite the final result.

A failed ACK publication is not an acknowledgement. When native replacement
may already have become visible, the helper preserves all affected bytes,
reports `durability_pending?`, and prevents conflicting reads, ACKs and later
manifest publications until it reconfirms that cursor. Reconciliation retries
use bounded backoff; callers may query status and then resume at the confirmed
cursor. Segment deletion occurs only after the barrier succeeds. If deletion
fails, the removed logical prefix is never restored to the index, and the
unreclaimed allocation remains charged. A terminal publication retry preserves
the same immutable final result and retention deadline, even if subsequent
retained ACKs change the current stream bounds.
Native maintenance can also reclaim a wholly acknowledged or explicitly dropped
segment left behind by an interrupted deletion. This requires the same locks,
verified terminal allocation and a newly confirmed manifest barrier. It does
not remove unreferenced tails or unknown files. The report includes
`ack_reclaimed_bytes` and `ack_reclamation_failures`; read-only inspection never
performs this reclamation.

## Native build retention and upgrades

New recoverable records pin the exact native executable SHA-256, byte size,
package version, target and maintenance wire version. `Sub.list/1` and recovery
reports expose this nonsecret identity as `artifact`; older version-one records
without a build pin remain readable by the version-one decoder. The protected
secret is not included in public entries.

Before replacing a deployed native executable, retain its verified installed
bytes with `mix sub.artifacts --retain DIRECTORY`. The directory must be an
administrator-controlled location outside recovery storage. The task creates a
target/digest-specific executable (`TARGET/SHA256/subd` or `subd.exe`) and
emits a JSON descriptor that also pins its package version. Supply
these descriptors from trusted deployment configuration as a list under the
`:sub` application's `:retained_native_helpers` key. Each descriptor must have
exactly the emitted string-key fields, including its absolute `path`. Retain
these files and descriptors until all active guardians and retained records that
need them are gone. The selector verifies size, SHA-256, target and the native
version response before opening a helper; missing, altered and ambiguous
artifacts fail closed. Recovery never searches for executable paths in records,
uses a record-supplied URL or downloads an executable at runtime.

The stable discovery fields are interpreted separately from the full record
schema. For an incompatible live schema, only the authenticated maintenance
floor is available: status, read/replay, explicit ACK, lifecycle event ACK,
health and forceful kill. Status marks the restricted connection with
`maintenance_only?`. Full mutation commands are rejected. If terminal
storage needs a different decoder, the current native executable requests its
pinned verified helper before authentication or mutation; that helper alone may
interpret and update its storage. Without the helper, the outcome remains
unavailable, bytes stay charged, and no current-decoder reclamation or relaunch
is attempted. Keep the helper directory and its parent directories protected
against modification by untrusted users. This is an operational trust boundary,
not a mechanism for trusting arbitrary executable content from a manifest.
