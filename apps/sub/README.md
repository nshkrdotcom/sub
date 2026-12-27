<p align="center">
  <a href="apps/sub"><img src="assets/sub.svg" width="200" height="200" alt="Sub" /></a>
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img alt="GitHub" src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" /></a>
  <a href="LICENSE"><img alt="MIT License" src="https://img.shields.io/badge/license-MIT-64748b" /></a>
</p>

# Sub

**Development API.** Keep the session on the VM that launched it. A bound
reference belongs to its endpoint. A write receipt describes delivery to
the pipe. The workload protocol determines whether a request completed.
Check the final containment result before releasing capacity.

Sub lets Elixir applications start a subprocess, send it binary input and
read stdout and stderr independently. Direct sessions follow the BEAM VM.
Source builds support x86-64 Linux and Windows.

## Stream a command

For a small answer, join the stdout chunks into a string.

```elixir
Sub.stream!(["git", "--version"]) |> Enum.join()
Sub.stream!(["git", "hash-object", "--stdin"], input: ["hello", "\n"]) |> Enum.join()
```

For a large file, stream both directions. This example requires `gzip` on PATH
and writes compressed bytes to `output.gz`.

```elixir
Sub.stream!(["gzip", "-c"], input: File.stream!("input.txt", 65_536))
|> Stream.into(File.stream!("output.gz"))
|> Stream.run()
```

Sub starts the command on first demand and runs it once. It closes stdin when
input ends. A slow destination applies backpressure automatically. Sub waits
for the next demand before acknowledging the previous stdout chunk and drains
stderr concurrently. The defaults are `timeout: 60_000` milliseconds including
consumption and `max_stderr_bytes: 1_048_576`. Exceeding either cancels the run.

Halting early with `Enum.take/2` cancels the command and waits for cleanup.
On full consumption, a nonzero exit raises with the result and stderr in the
exception’s `detail`. A failed run can leave a partial file. Use `Sub.reduce/4`
to keep the exit status and stderr alongside your accumulated answer.

[Try the examples](guides/getting-started.md) with Git on Linux or Windows.

- Use `Sub.run/3` for small answers and a final exit status.
- Use `Sub.stream/3` on a session to process a patch larger than its output window.
- Use `Sub.write/3` and `Sub.close_stdin/2` when you control when input ends.

## One-shot commands

```elixir
Sub.run("/usr/bin/sort", [],
  input: "z\na\n", max_input_bytes: 4096, max_output_bytes: 8192, timeout: 5000)
```

Run closes stdin and drains both pipes concurrently. Each required byte limit
is 0-64 MiB. Both binaries share the output cap. A separate 256 KiB native window
bounds unacknowledged output. Completion returns
`{:ok, %{result: result, stdout: out, stderr: err}}` even on nonzero exit.
Execution gets 1-60,000 ms and cleanup gets up to 15 seconds. Overflow or
timeout triggers cancellation. Errors preserve uncertainty and return no partial
bytes. Never automatically replay a command.

## Working with a session

1. Call `Sub.spawn/3` with an absolute executable path and a list of binary
   arguments. Sub passes the arguments directly to the executable without a shell.
2. Send input with `Sub.write/3`. Use the operation ID with `Sub.await_write/3`
   to check pipe delivery. Close stdin with `Sub.close_stdin/2` when finished.
3. Drain captured channels with `Sub.read/4`, concurrently when both can fill.
   After processing consecutive bytes, acknowledge the cursor for that channel
   with `Sub.ack/3`. Both channels share the retained output budget.
4. Use `Sub.status/1` for a snapshot or `Sub.monitor/1` for notifications.
   Call `Sub.wait/2` for the final result. Check cleanup and stream outcomes
   alongside the exit code. Call `Sub.forget/1` only after confirmed cleanup.

Use positive timeouts up to 60 seconds for reads and waits. A wait timeout
leaves the process running. Request a graceful stop with `Sub.cancel/2` or
escalate with `Sub.kill/2`. Repeating a cancellation preserves the original
grace deadline. Start and ordered writes use operation IDs. Closing stdin,
cancelling and killing request changes to session state.

### Launch and demand rules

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

## Process ownership

| Platform | What Sub owns |
| --- | --- |
| Linux (default) | The root only. Descendants can outlive the root. |
| Linux with `containment: :group` | The new process group. Requires pidfd group signaling. On leader exit the guardian forces remaining members and checks for an empty group. Escaped processes are outside the guarantee. |
| Windows | A private Windows Job for the session. |

Use `Sub.capabilities/0` to check `containment_available`. A group request
never downgrades to root. `Sub.interrupt/2` sends one Linux SIGINT without
starting cancellation. Success means submission, and lost replies must
not be retried automatically. Windows pipe sessions report
`:unsupported_capability`. Write protocol interrupt bytes with `Sub.write/3`.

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
charged; unrelated verified capacity is still available. A reservation that
never received START can retire after its original actor ends. A post-launch
START failure with an available guardian retains that session for observation
and cleanup, even if its caller stopped waiting. Use the original session ID
with `Sub.lookup/1`; never issue a new START to reconcile an unknown result.

`Sub.reconcile/0` returns configured capacity, remaining capacity, phase counts,
outstanding rows, oldest unresolved age and the safe next action. It does not
clear a row or treat a missing actor as cleanup. Validated confirmed terminal
proof must match the original session, incarnation and operation before shrink
or forget. Lower limits do not erase previously acquired debt.
Terminal replies require the ledger write to succeed. Ledger failure ends the
actor without acknowledging an unrecorded transition; the persisted row still
determines whether restart can retire it or must retain uncertain custody debt.

### Startup slots

Before validation, spawn acquires one of 32 transient startup slots. Only a
bounded validated configuration can enter its slot; the supervisor receives
an identity ticket instead of the configuration. Dead callers are reclaimed
on demand, and stale tickets cannot launch a replacement caller's workload.
Expired tickets cannot start a new workload. A stalled OTP supervisor can
still delay the caller returning; the deadline does not interrupt its call.
Namespace custody/output quotas remain separate from these transient slots.

### Request slots

Per session, request admission has 60 ordinary slots, three progress slots and
one stop-only slot. Progress and stop requests may also use ordinary capacity.
A request rejected with `:busy` has not been submitted. A bounded request is
stored in the session's ETS table before a small notification is sent; dead
unclaimed submissions are reclaimed on demand. If the caller remains alive,
an expired unclaimed request can occupy its slot until the session consumes
and rejects it. Once claimed, only the session releases the slot, including
after caller loss. One cancellation or kill request can pass queued work and
reach the owner while an ordinary reply is pending. Both replies are checked
in order. Startup, implicit write offset discovery, forget and successive
stop requests stay serialized. An earlier cancellation or kill can still
occupy the reserved stop slot. A later stop request can
return `:busy` when all eligible slots are full; `:busy` means the request has
not been submitted. A missing receipt still requires reconciliation.

### Native transport

A correlated native exchange fixes a progress deadline at submission:
now plus the caller remaining time, clamped to 5–60 seconds. Expired callers
cannot begin an effect. Connect, send and response share that absolute end;
unsolicited events do not reset it. A pipelined stop has its own bounded end. A missing or invalid receipt closes that connection rather
than resending a possibly committed operation. The linked I/O executor directly
owns the linked OTP port; there is no separate forwarding actor. Native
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

## Build and test

Source builds require Elixir 1.18 or later. Both the running OTP release and the
OTP release used to compile Elixir must be at least 28. The running release must
be at least as new as the Elixir build OTP.

From the repository root, install the Elixir and OTP versions in
`.tool-versions` and the Rust toolchain in `native/rust-toolchain.toml`.
On Windows, first enter the signed development session with `scripts/dev.ps1`
using your approved signing certificate. Keep Windows policy enabled.

```sh
cd apps/sub
mix deps.get --only test
mix test --warnings-as-errors
```

Mix builds `subd` and the test witness from the same native package. Live
conformance tests use isolated private directories without a separate
launcher or namespace setup. For an external compilation cache, set
`CARGO_TARGET_DIR` on Linux or `SUB_DEV_CACHE_ROOT` on Windows. Use a private
cache with a single writer.


See the repository README for release assembly and full qualification.

## License

MIT - Copyright (c) 2026 nshkrdotcom. See [LICENSE](LICENSE).
