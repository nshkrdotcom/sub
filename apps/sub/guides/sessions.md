# Direct sessions and recovery within a VM

Use this reference when your application owns the session and manages its
own reads and writes. The [examples](getting-started.md) show the common
synchronous calls. For recovery after VM loss, choose SubInd before launch.

## Custody with an application channel

A worker can use its own authenticated socket or RPC protocol while Sub
continues to own its process. Select streams through the normal launch options:

```elixir
{:ok, handle} =
  Sub.spawn(executable, args,
    stdin: :closed,
    stdout: :discard,
    stderr: :discard
  )
```

This layout prepares null child bindings and no managed stream engine. Status,
deadlines, cancellation, root observation and scope cleanup still operate.
To capture bounded diagnostics, choose `stderr: :capture` and drain it while
your application uses its own channel. No extra mode flag is necessary.

Closed at launch differs from sending a close request later. With `:closed`,
no input writer can delay EOF. A captured stream can still truncate or fail
independently of root exit and cleanup. An application reply establishes only
the application's own semantics; Sub receipts establish byte or process facts.
Authenticate the worker endpoint and fence stale controllers in that protocol.

## Who stops the child?

`Sub.stream!/2` starts a command on demand and cancels it when you halt
early. `Sub.stream/3` reads an existing session. Taking one item from that
reader leaves the session and its last chunk available to the owner.

If a worker appears stuck, check both captured channels. A full stderr
buffer can block a worker even while you are waiting for stdout. Drain
both, acknowledge processed data and close stdin when the worker expects
EOF. A repeated ACK at the current cursor succeeds without another event.
An invalid ACK leaves the cursor and event sequence unchanged.

For an owned session, request the configured shutdown sequence with
`Sub.cancel/1`. Repeating it preserves the original grace period. Use
`Sub.kill/1` if you need to force a stop. Keep draining captured output,
then call `Sub.wait/2` and check `cleanup` against the scope you requested.
A wait timeout only ends the wait. Keep the handle until you can confirm
cleanup and finish reading the output you need, then call `Sub.forget/1`.

## Diagnosing a command timeout

After acquisition, a timeout from `Sub.reduce/4` or `Sub.run/3` includes
`detail.trigger` and a `detail.progress` entry for each of stdin, stdout
and stderr, even if a worker has already exited. The trigger tells you
which worker or deadline the coordinator observed first. A reader can
legitimately wait a long time for EOF while another stream moves.

Compare `setup_ms` with `elapsed_ms` in the error detail. Both use the
caller's monotonic clock from entry. The native result measures a separate
lifetime. Each stream records the last confirmed byte offset, its age in
`idle_ms`, the current or last operation, its duration in `operation_ms`
and the worker status. An output offset advances only after acknowledgement.
An input offset advances after a confirmed write. A long `:reducer` operation
points to the consumer. A long `:ack` means the consumer already returned.

## Sending an interrupt

On Linux, `Sub.interrupt/2` sends SIGINT to the root process or to the
original process group if you requested `:group`. A shell can move a job
into a different group. Check the session’s scope before using interrupt
to stop a job. Success confirms signal submission only. Windows pipe
sessions return `:unsupported_capability`.

Writing `<<3>>` or `<<4>>` to a pipe sends data. Use `Sub.close_stdin/2`
when a pipe reader needs EOF. Use cancellation to start the configured
shutdown sequence and inspect the result for cleanup evidence.

## Terminal requests

Check `Sub.capabilities/0` before choosing an interactive program. Current
Linux and Windows guardians report `terminal: :none` and `terminal_resize: false`.
An explicit terminal request returns `:unsupported_capability` before the
program starts. Sub never silently runs an interactive program on pipes.

Direct session startup recognizes `terminal: %{rows: 24, cols: 80}`. Both
dimensions must be integers from 1 through 32,767. This is the wire range.
A future backend may impose lower resource limits. The only compatible
routes are writable stdin, captured stdout and merged stderr. Leave those
options out to select them automatically. Invalid geometry or conflicting
routes return `:invalid_spec`. The command helpers only accept pipe options.

The guardian confirms its terminal revision during attachment. A separate
probe cannot authorize a launch. This keeps older helpers safe and avoids
assuming that terminal echo, byte handling or input closure match a pipe.

## Launch and demand rules

Use absolute executable and working directory paths for the execution host.
Linux paths start with a slash. Windows accepts drive-rooted paths and ordinary
UNC server/share paths. Device paths and drive-relative paths are unsupported.
Use an explicit interpreter executable for scripts. The interpreter template
expands `:executable` and `:args` literally, without shell interpolation by Sub.
Cancellation takes an ordered subset of interrupt then terminate, followed
by `kill: 0`. Windows skips unsupported signal stages.

Use `Sub.stream/3` with a cursor and optional `:timeout` and `:max_bytes`.
The default `ack: :manual` leaves acknowledgement to the caller.
With `ack: :on_next`, asking for another item acknowledges the preceding
data or gap. Early halt leaves the last item outstanding. An invalid option
or failed operation yields one error and stops. Do not advance a second
reader's ACK concurrently unless you coordinate their cursors.

## Bounded asynchronous commands

```elixir
deadline = System.monotonic_time(:millisecond) + 5000
{:ok, ticket} = Sub.spawn_async(executable, args, owner: self(), owner_death: :terminate,
                               deadline: deadline)
{:ok, handle} = Sub.await(ticket, 5000)
{:ok, session} = Sub.bind(handle)
{:ok, request} = Sub.submit(session, :status, deadline: deadline)
receive do
  {:sub_reply, ^request, result} -> result
after
  max(0, deadline - System.monotonic_time(:millisecond)) -> :reconcile
end
```

Bind once in the long-lived endpoint. Pair it with `Sub.unbind/1` in the
same process when done. Track its monitor and outstanding tickets
until reply or binding loss. Immediate refusal produces no message. Keep a
write's original 16-byte ID and offset when submitting
`{:write, bytes, [op_id: id, expected_offset: offset]}`. A timeout can follow
delivery. Reconcile through `{:write_status, id}`. Use `{:read, channel, cursor,
size}` and acknowledge contiguous consumption with `{:ack, channel, next}`.
The session owns one Port to one guardian watching this VM. Direct has no
remote route. Across both products use either a local monotonic millisecond
deadline or a relative timeout. Optional trace fields are a 16-byte trace_id,
8-byte span_id and nil or 8-byte parent_span_id. IDs must be nonzero.

## Launch diagnostics

For `:spawn_failed` at `:start`, inspect `error.detail["launch"]` when present.
Its string keys `phase`, `cause` and `os_code` identify the failed operation
without exposing arguments. For example, a missing cwd reports `cwd` and
`not_found`. A missing executable or its interpreter reports `launch` and
`not_found`. Permission failures use `permission_denied`. Cleanup evidence
and retry policy remain separate from diagnostics.

A descendant can keep an inherited pipe open after the root exits. If the
drain deadline expires, output may be truncated even after a successful exit.

## Session limits and cleanup

Use `Sub.observation/1` to check the actual scope (`:root`, `:group` or
`:strong`). A Windows Job reports `:strong`. Only a fresh final status with
matching cleanup can yield `:confirmed`. Its `proof_id` correlates that
observation and can change after reconnect or a later revision. Keep the
original handle for control.

Direct sessions have no persistent recovery. The namespace reserves retained-output capacity,
not total RSS. Unknown acquisition/custody can retain admission debt until VM
restart. A lost controller is not a confirmed cleanup.

### Admission failures

The ledger survives registry, coordinator and session supervisor restarts.
Its own restart restores bounded VM-lifetime rows and original monitors while
live sessions keep progressing. An engaged row with unavailable proof remains
charged. Unrelated verified capacity is still available. A reservation that
never received START can retire after its original actor ends. A post-launch
START failure with an available guardian retains that session for observation
and cleanup, even if its caller stopped waiting. Use the original session ID
with `Sub.lookup/1`. Never issue a new START to reconcile an unknown result.

`Sub.reconcile/0` returns configured capacity, remaining capacity, phase counts,
outstanding rows, oldest unresolved age and the safe next action. It does not
clear a row or treat a missing actor as cleanup. Validated confirmed terminal
proof must match the original session, incarnation and operation before shrink
or forget. Lower limits do not erase previously acquired debt.
Terminal replies require the ledger write to succeed. Ledger failure ends the
actor without acknowledging an unrecorded transition. The persisted row still
determines whether restart can retire it or must retain uncertain custody debt.

### Startup slots

Before validation, spawn acquires one of 32 transient startup slots. Only a
bounded validated configuration can enter its slot. The supervisor receives
an identity ticket instead of the configuration. Dead callers are reclaimed
on demand, and stale tickets cannot launch a replacement caller's workload.
Expired tickets cannot start a new workload. A stalled OTP supervisor can
still delay the caller returning. The deadline does not interrupt its call.
Namespace custody/output quotas remain separate from these transient slots.

### Request slots

Per session, request admission has 60 ordinary slots, three progress slots and
one stop-only slot. Progress and stop requests may also use ordinary capacity.
A request rejected with `:busy` has not been submitted. A bounded request is
stored in the session's ETS table before a small notification is sent. Dead
unclaimed submissions are reclaimed on demand. If the caller remains alive,
an expired unclaimed request can occupy its slot until the session consumes
and rejects it. Once claimed, only the session releases the slot, including
after caller loss. One cancellation or kill request can pass queued work and
reach the owner while an ordinary reply is pending. Both replies are checked
in order. Startup, implicit write offset discovery, forget and successive
stop requests stay serialized. An earlier cancellation or kill can still
occupy the reserved stop slot. A later stop request can
return `:busy` when all eligible slots are full. `:busy` means the request has
not been submitted. A missing receipt still requires reconciliation.

### Native transport

A correlated native exchange fixes a progress deadline at submission:
now plus the caller remaining time, clamped to 5–60 seconds. Expired callers
cannot begin an effect. Connect, send and response share that absolute end;
unsolicited events do not reset it. A pipelined stop has its own bounded end. A missing or invalid receipt closes that connection rather
than resending a possibly committed operation. The linked I/O executor directly
owns the linked OTP port. There is no separate forwarding actor. Native
transport loss does not prove cleanup and cannot release uncertain custody.
The local BEAM is a trusted boundary. These limits bound
admitted payloads, not arbitrary BEAM mailboxes, stale ticket traffic,
caller memory, or total RSS.

### Local wait outcomes

`Sub.await(ticket, timeout)` only observes that ticket. A local wait expiry is
`:timeout` at `:await`, retry `:reconcile`, with `detail.scope == :local_wait`
and the original operation ID. It does not release the ticket or dispatch
again. Await the same ticket to observe its later result. An already queued
native rejection stays that rejection. Run's `:worker_failed`, `:cancelled`
and `:output_limit` are local orchestration outcomes, not native wire codes.
Run consumes only its own helper monitor and result signals.

## Reading the last marker

When a read returns `eof?: true`, inspect `truncation`. A normal end has
`nil`. A drain deadline or native read failure yields `:drain_timeout` or
`:read_failure`, respectively. The marker advances no bytes. Check the final
`output_complete?` as well, since an earlier gap can precede a normal end.
