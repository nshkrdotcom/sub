# Sub — direct foundation

Sub supervises subprocesses from Elixir on x86-64 Linux and Windows.
The public API runs direct, VM-bound sessions. Independent local recovery is
private engineering work. Distribution, terminals and privileged launch are
outside the current source-build profile.

## Develop

Install the pinned native toolchain (`native/rust-toolchain.toml`), Elixir and OTP
from `.tool-versions`. On Linux, run from `apps/sub`:

```sh
mix deps.get --only test
mix test --warnings-as-errors
```

On Windows, enter the signed development session with `scripts/dev.ps1` from
repository root, then run the same Mix commands in `apps/sub`. Use your normal
approved signing certificate; do not disable Windows policy. The Mix compiler
builds `subd` and the test witness from the actual single native package.
An optional external `CARGO_TARGET_DIR` (Linux) or `SUB_DEV_CACHE_ROOT` (Windows)
keeps compilation caches out of the checkout. Use a private, single-writer cache.

Run `cargo test --locked` from `native` for native ownership, retention and
protocol tests. The Mix suite creates isolated private directories for live
conformance tests. No separate namespace setup or test launcher is needed.
See [maintenance](../../docs/maintenance.md) for the qualification boundary.

## Direct sessions

Use an absolute executable path and a binary argument vector. Sub never inserts
a shell. `Sub.spawn/3`, `write/3`, `await_write/3`, `close_stdin/2`, `read/4`,
`ack/3`, `status/1`, `wait/2`, `cancel/2`, `kill/2`, `monitor/1`, and `forget/1`
are the foundation. Consume captured stdout and stderr concurrently where needed;
ACK contiguous delivered cursors to release the shared output budget.
Operation IDs identify START and ordered writes. Close, cancel and kill are
state requests. Repeating cancel preserves the grace deadline. Use kill for
explicit escalation and wait for the native final result. A wait timeout is not a kill. `forget` requires confirmed owned cleanup.
Use bounded positive caller timeouts (up to 60 seconds for read/wait requests).

Linux owns only the root (pidfd VM watch, parent-death signal and unreaped child
identity); descendants are outside its ownership guarantee. Windows uses a private
Job. A root exit is not evidence that inherited output reached EOF. Drain timeout
can produce truncated output. This is **not** a portable whole-tree supervisor yet.

Direct sessions have no persistent recovery. The namespace reserves retained-output capacity,
not total RSS. Unknown acquisition/custody can retain admission debt until VM
restart; a lost controller is not a confirmed cleanup. Resource and failure
qualification continues for the private independent profile.

### Admission failure boundary

The registry, admission ledger and session supervisor restart together. If the
admission ledger is lost while any reservation is outstanding, new spawns fail
with `:namespace_unverifiable` for the rest of that VM. This is intentional
fail-closed behavior, not automatic recovery. Restart the VM after investigating
owned-process cleanup. A caller-abandoned START is closed instead of leaving an
unclaimed live session. A startup reservation that never receives START expires.

Before validation, spawn acquires one of 32 transient startup slots. Only a
bounded validated configuration can enter its slot; the supervisor receives
an identity ticket instead of the configuration. Dead callers are reclaimed
on demand, and stale tickets cannot launch a replacement caller's workload.
Expired tickets cannot start a new workload. A stalled OTP supervisor can
still delay the caller returning; the deadline does not interrupt its call.
Namespace custody/output quotas remain separate from these transient slots.

Per session, request admission has 60 ordinary slots, three progress slots and
one stop-only slot. Progress and stop requests may also use ordinary capacity.
A request rejected with `:busy` has not been submitted. A bounded request is
stored in the session's ETS table before a small notification is sent; dead or
expired unclaimed submissions are reclaimed on demand. Once claimed, only the
session releases the slot, including after caller loss. Cancellation can pass
queued observations and input work but cannot interrupt a native request
already in flight. A correlated native round trip has an independent five-second
transport deadline. A missing or invalid receipt closes that connection rather
than resending a possibly committed operation. The linked I/O executor directly
owns the linked OTP port; there is no separate forwarding actor. Native
transport loss does not prove cleanup and cannot release uncertain custody.
The local BEAM is a trusted boundary. These limits bound
admitted payloads, not arbitrary BEAM mailboxes, stale ticket traffic,
caller memory, or total RSS.
