# Choosing an execution mode

Start with **Local Direct and managed pipes** for a command that runs on this machine and should stop with the VM. Use `Sub.run/3` for a small result or `Sub.stream!/2` for a pipeline. Change only the choices your workload needs.

## 1. Should the program survive a BEAM restart?

- **Direct** fits commands and workers that belong to the current controller. Loss of the local VM or expiry of the remote controller lease initiates shutdown. A stop request, process exit and confirmed cleanup of the requested scope are distinct observations.
- **Independent** fits expensive or long-running work that a replacement controller needs to find again. Your application must save the recovery anchor, launch bytes and claim ID **before** calling `SubInd.prepare/3`. By default the guardian retains the workload on disconnect. Choose `detach_policy: :terminate_on_lease_expiry` and a finite lease if unattended work must stop. Reclaiming the process does not restore an application socket, a lost reply or a foreign object handle.

If only the calling Elixir process needs to go away while the same VM stays up, consider `Sub.spawn/3` with `owner_death: :detach`. Independent custody is for crossing the VM boundary.

## 2. Which machine has the executable and its inputs?

| Lifetime | On this host | On a host running `sub-agent` |
| --- | --- | --- |
| Direct | [`Sub.run/3` or `Sub.spawn/3`](getting-started.md) | [`SubRemote.run/5` or `SubRemote.spawn/5`](remote-agent.md#direct-custody) with an approved profile |
| Independent | [`SubInd.Local.client/0`](independent.md) and an absolute path | [`SubIndRemote.client/1`](remote-agent.md#launch-an-approved-profile) and an approved profile |

Both Independent clients use the same `SubInd.plan/5`, `prepare/3`, `connect/3` and [recovery procedure](https://github.com/nshkrdotcom/sub/blob/main/core/sub_ind_core/guides/recovery.md). Remote control and managed data use separate mutual TLS 1.3 listeners. The execution host needs the native agent and helpers. A remote-only Elixir controller can skip local native builds with `config :sub, native: :none`.

## 3. Interaction: which bytes should cross the guardian?

Each of the four routes supports all three layouts. Choose pipes using launch options. Sub leaves authentication of any separate application channel to you.

| Interaction layout | Pipe selection | Best fit |
| --- | --- | --- |
| **Managed pipes** | `stdin` open or closed; `stdout` / `stderr` captured by Sub | CLI tools, compilers, compressors, line/chunk filters, and scripts that speak standard pipes and benefit from bounded cursor-acknowledged backpressure. |
| **Custody-only** | `stdin` closed; `stdout` and `stderr` discarded | Services that log elsewhere and speak their own wire protocol over a local Unix socket, Windows Named Pipe, or direct mutual TLS 1.3 socket. Instantiates zero managed stream threads in the guardian. |
| **Hybrid** | `stdin` closed; `stdout` discarded; `stderr` captured (or custom selection) | Persistent language guests (such as Snakepit Python/Rust workers) and sidecars that serve high-rate RPC directly over local IPC or mTLS while relying on the guardian to retain bounded crash diagnostics on `stderr`. |

For example, a server that accepts requests on its own socket can keep a bounded diagnostic tail with these launch options:

```elixir
[
  stdin: :closed,
  stdout: :discard,
  stderr: :capture,
  output: %{bytes: 65_536, overflow: :drop_oldest, retention_ms: 30_000}
]
```

Here a slow reader can miss older bytes. Handle reported gaps. Choose `overflow: :block` and keep draining and acknowledging stderr if every byte matters. For custody-only, discard stderr too and set the output budget to zero. Remote profiles must authorize the selected layout.

## Concrete workload recipes

| Workload | Recommended mode | Entry point & configuration |
| --- | --- | --- |
| Short command with bounded input and output (`git rev-parse`, `sha256sum`, quick checks) | `Local · Direct · Managed` | `Sub.run/3` with explicit input, output and time limits |
| Multi-gigabyte streaming filter (`gzip`, `ffmpeg`, archive hashing) | `Local · Direct · Managed` | `Sub.stream!(cmd, input: File.stream!(path, 65_536))` (use explicit byte chunks rather than line mode) |
| Streaming command where nonzero exit codes carry meaning (`git diff`, `rg`) | `Local · Direct · Managed` | `Sub.reduce(cmd, 0, fn chunk, n -> {:cont, n + byte_size(chunk)} end)` |
| Multi-turn conversational CLI or custom read/ack state machine | `Local · Direct · Managed` | `Sub.spawn/3` with `Sub.write/3`, `Sub.read/4`, `Sub.ack/3` (or non-blocking `Sub.bind/1` + `Sub.submit/3`) |
| Local Python or Rust guest speaking high-throughput local IPC | `Local · Direct · Hybrid` (or `Custody-only`) | `Sub.spawn/3` with closed `stdin`, direct Unix socket / Named Pipe data carrier, and optional `stderr` capture |
| Local model or indexing daemon surviving Elixir code deploys | `Local · Independent · Hybrid` | `SubInd.Local.client/0` with a durable launch record, direct local IPC socket, and bounded `stderr` retention |
| Ephemeral batch build or media job on a remote worker machine | `Remote · Direct · Managed` | `SubRemote` over `SubAgent` (`config :sub, native: :none` on the BEAM controller) |
| Persistent GPU inference server surviving BEAM restarts on another host | `Remote · Independent · Hybrid` | `SubIndRemote` over `SubAgent` for custody and diagnostics, paired with direct mutual TLS 1.3 for application RPC |

## Choosing among the Direct functions (`Sub`)

When `Local · Direct · Managed` is the right mode, pick the simplest call that gives you the evidence you need:

1. **`Sub.run/3`** buffers `stdout` and `stderr` under one combined `:max_output_bytes` ceiling (up to 64 MiB) and returns `{:ok, %{result: result, stdout: out, stderr: err}}` even when the program exits nonzero. If a timeout or cap triggers cancellation, no partial output bytes are returned.
2. **`Sub.stream!/2`** turns `stdout` into a single-pass `Enumerable.t()` started on first demand. Downstream backpressure pauses chunk acknowledgments automatically. Halting early (`Enum.take/2`) cancels the child and waits for cleanup; reading to completion raises on nonzero exit with `result` and `stderr` attached to the exception.
3. **`Sub.reduce/4`** folds `stdout` one chunk at a time without materializing the stream in memory and returns `{:ok, %{result: result, stdout: acc, stderr: stderr}}` on both zero and nonzero exits. Returning `{:halt, partial}` initiates cancellation and settles cleanup before returning.
4. **`Sub.spawn/3`** hands you a session `Handle.t()` when writing and reading do not follow a single linear pipeline, or when halting a `Sub.stream/3` reader should leave the child process running. Add `Sub.bind/1` and `Sub.submit/3` when an OTP `GenServer` or `gen_statem` cannot block inside a synchronous read or write call.

## When Sub is the wrong tool

- **Interactive terminal applications (`vim`, `htop`, password prompts expecting a TTY):** PTY and ConPTY backends are outside `0.2.0`; terminal requests refuse cleanly before process creation (see [sessions](sessions.md#terminal-requests)).
- **Externally owned daemons (`systemd` units, Kubernetes pods, shared databases):** If another supervisor already owns the process lifetime, do not wrap a client proxy in Sub custody. Connect directly over your application transport (for example Snakepit's attached `Worker.Endpoint` over mutual TLS) without claiming a right to stop the remote process.

## Failure nuances worth designing around

- **Missing launch replies.** Reconcile the original Independent launch. Missing records, changed identities and incomplete evidence require investigation. Preserve the reservation and avoid a second launch.
- **Linux `:root` versus `:group` containment:** Local Linux defaults to `:root` tracking (`pidfd` on the immediate child). Pass `containment: :group` to cover helpers that remain in the original process group. Verify `containment_available` via `Sub.capabilities/0` at startup. Windows uses `:strong` containment in a private Job.
