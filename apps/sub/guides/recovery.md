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
Expired records are eligible for reclamation on subsequent native admission only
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
