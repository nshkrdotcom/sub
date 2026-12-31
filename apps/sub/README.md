<p align="center">
  <img src="assets/sub.svg" width="200" height="200" alt="Sub" />
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" alt="GitHub repository" /></a>
  <a href="#license"><img src="https://img.shields.io/badge/license-MIT-64748b" alt="MIT License" /></a>
</p>

# Sub · local and remote execution

**Unreleased, incomplete foundation source.** The `0.2.0` metadata reserves the
new package boundary. The native agent and BEAM remote transport are not yet a
compatible service, Remote Direct's replacement lifecycle is incomplete, and
the new system has not been built or qualified. These inherited usage examples
are not evidence that the replacement currently supports their positive cells.
The repository's `docs/foundation.md` records the remaining source work. Do not
publish or deploy this checkout as a completed release.

Use Sub to run a command, process a large file or talk to a worker from
Elixir. With Direct custody, a native guardian watches the VM and stops the workload if the VM
exits. Within the VM, the session’s owner policy determines what happens
when a calling process dies.

Sub manages only the pipes you request. With stdin closed and both outputs
discarded, the guardian owns custody with no managed stream engine. Your
application can talk directly to a worker's own service endpoint; capturing
only stderr keeps bounded diagnostics separate from that traffic.
A program that needs an interactive terminal will need a PTY or ConPTY backend. See the
[session guide](guides/sessions.md#terminal-requests) for how Sub handles that request.

For a worker that must survive a VM restart, construct a local client with
`SubInd.Local.client()` and follow the [Independent workflow](https://github.com/nshkrdotcom/sub/tree/main/core/sub_ind_core/guides/getting-started.md).
The same application supplies both providers. See [local setup](guides/independent.md) and [remote execution](guides/remote-agent.md) for authorized profiles, including bounded Direct commands with closed stdin. Direct runs do not open a durable namespace.

For Direct, choose the interface that matches how you intend to read output.

| Interface | Input | Who controls the lifetime? |
| --- | --- | --- |
| `run/3` | Absolute path, arguments and a bounded binary | Sub drains both channels and returns the result. |
| `stream!/2` | Command list and optional input enumerable | First demand starts the child. Halting cancels it. |
| `reduce/4` | Command list, accumulator and reducer | The reducer can finish early and request cancellation. |
| `spawn/3` | Absolute path and arguments | You manage a session. Halting a `stream/3` reader leaves the session open. |

## Run a command

`Sub.run/3` passes the argument list directly to an absolute executable. This
example asks Git for the object ID of a short message.

```elixir
git = System.find_executable("git") || raise "Install Git first"

{:ok, output} =
  Sub.run(git, ["hash-object", "--stdin"],
    input: "hello\n",
    max_input_bytes: 1_024,
    max_output_bytes: 8_192,
    timeout: 5_000
  )

IO.inspect({output.result.root_exit, output.stdout, output.stderr})
```

Sub closes stdin when the input ends and drains stdout and stderr concurrently.
A nonzero exit is a completed command. Inspect `root_exit` to decide whether
the program succeeded.

Set each byte limit between 0 and 64 MiB. The output limit covers both streams
together. The command timeout is 1–60,000 ms. Overflow or timeout triggers
cancellation, with up to 15 seconds for cleanup. A failed run returns no
partial bytes. If the outcome is uncertain, reconcile the original session
before deciding whether another attempt is safe.

## Stream large inputs and outputs

Use `Sub.stream!/2` for a single pass over stdout. Bare executable names use
the caller's PATH. Prefer absolute paths outside a trusted environment.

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
For a longer stream, set `timeout:` up to 86,400,000 ms. Startup remains
limited to 60 seconds. A child can exit successfully with incomplete input.
See [input and cleanup behavior](guides/getting-started.md#stream-a-command).

Halting early with `Enum.take/2` cancels the command and waits for cleanup.
On full consumption, a nonzero exit raises with the result and stderr in the
exception’s `detail`. A failed run can leave a partial file. Use `Sub.reduce/4`
to keep the exit status and stderr alongside your accumulated answer.

```elixir
{:ok, output} =
  Sub.reduce(["git", "--version"], 0, fn chunk, count ->
    {:cont, count + byte_size(chunk)}
  end)

IO.inspect({output.stdout, output.result.root_exit})
```

Here `output.stdout` is the byte count. The reducer can also return
`{:halt, partial}` to cancel. The [getting started guide](guides/getting-started.md)
covers partial results, cleanup and handling large output.

## Manage a session

Choose `Sub.spawn/3` when you need to send multiple requests, inspect a live
worker or decide when to close stdin. By default the session stops when
its owner dies. Set `owner_death: :detach` to leave it available within the
same VM.

1. Call `Sub.spawn/3` with an absolute executable path and a list of binary
   arguments. Sub passes the arguments directly to the executable without a shell.
2. Start readers for captured channels before sending large inputs. Drain
   stdout and stderr concurrently when both can fill. With `Sub.read/4`,
   acknowledge consecutive bytes with `Sub.ack/3` on each channel. Both
   channels share the output budget.
3. For piped input, send bytes with `Sub.write/3`. Use the operation ID with
   `Sub.await_write/3` to check pipe delivery. Call `Sub.close_stdin/2` when
   the worker should receive EOF.
4. Use `Sub.status/1` for a snapshot or `Sub.monitor/1` for notifications.
   Call `Sub.wait/2` for the final result. Check cleanup and stream outcomes
   alongside the exit code. Call `Sub.forget/1` only after confirmed cleanup.

Use positive timeouts up to 60 seconds for reads and waits. A wait timeout
leaves the process running. Request a graceful stop with `Sub.cancel/2` or
escalate with `Sub.kill/2`. Repeating a cancellation preserves the original
grace deadline. Start and ordered writes use operation IDs. Closing stdin,
cancelling and killing request changes to session state.

`Sub.stream/3` reads a session you already own. Halting that view leaves the
session running. In contrast, `Sub.stream!/2` starts and manages its own command.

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

A descendant can hold a pipe open after the root exits. Check output
completeness as well as cleanup scope. The [session reference](guides/sessions.md)
covers launch errors, asynchronous requests, output credit, capacity and
reconciliation after a lost reply.

## Build from source

Source builds support x86-64 Linux (GNU) and Windows (MSVC). Use Elixir 1.18
or later, compiled for OTP 28 or later. The running OTP version must be at
least as new as the one used to build Elixir. The repository pins the Elixir,
OTP and Rust toolchains in `.tool-versions` and `native/rust-toolchain`.
On Windows, use the signed development session in `scripts/dev.ps1` with
your approved signing certificate.

Keep the [workspace](https://github.com/nshkrdotcom/sub) layout intact.
Add `{:sub, path: "../sub/apps/sub"}` to a sibling project's dependencies.
Mix builds and verifies `subd` and `subd_ind` from the checkout. Set `config :sub, native: :none` at build time for remote-only use. To run the app tests from
the repository root, use the following commands.

```sh
cd apps/sub
mix deps.get --only test --check-locked
mix test --warnings-as-errors
```

Tests create isolated private directories. For a private, single-writer build
cache, set `CARGO_TARGET_DIR` on Linux or `SUB_DEV_CACHE_ROOT` on Windows.
See [deployment and maintenance](https://github.com/nshkrdotcom/sub/blob/main/docs/maintenance.md)
for release assembly and verification.

## License

Copyright © 2026 nshkrdotcom. Released under the [MIT License](LICENSE).
