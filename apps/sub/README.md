<p align="center">
  <img src="assets/sub.svg" width="200" height="200" alt="Sub" />
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" alt="GitHub repository" /></a>
  <a href="#license"><img src="https://img.shields.io/badge/license-MIT-64748b" alt="MIT License" /></a>
</p>

# Sub (`apps/sub`)

Use `Sub` for a command on this machine and `SubRemote` for one behind an authenticated agent. For a process that should survive a controller restart, use `SubInd` with a client from `SubInd.Local.client/0` or `SubIndRemote.client/1`.

> **Unreleased source.** This checkout uses Sub `0.2.0` with Snakepit and SnakeBridge `2.0.0`. See [source status and development evidence](https://github.com/nshkrdotcom/sub/blob/main/docs/foundation.md#source-status).

## Choosing an interaction layout

See [Choosing an execution mode](guides/choosing-a-mode.md) for a decision guide with examples for all four routes and three layouts. Sub allocates only the stream machinery you ask for:

- **Managed pipes (default):** `stdin`, `stdout`, and `stderr` travel through the guardian under a shared output budget. For explicit sessions, choose `overflow: :block` for backpressure and acknowledge consumed bytes.
- **Custody-only (`stdin` closed, both outputs discarded):** Instantiates zero managed stream threads or retention buffers. Your Elixir application talks directly to the worker over its own Unix socket, Windows Named Pipe, or mutual TLS endpoint while the guardian enforces containment and reports exit evidence.
- **Hybrid (direct application channel + captured `stderr`):** Application RPC bypasses the guardian completely while `stderr` is captured inside a bounded diagnostic ring independently of that channel. Drain the capture or choose an explicit overflow policy.

Interactive terminal programs require a PTY or ConPTY backend, which is refused cleanly before launch in `0.2.0` (see [terminal requests](guides/sessions.md#terminal-requests)).

## Choosing a Direct interface

For VM-bound local commands through `Sub`, pick the entry point that matches how you consume output and manage lifetime:

| Function | Input model | Lifetime & backpressure behavior |
| --- | --- | --- |
| `Sub.run/3` | Absolute executable path, argv list, optional binary `:input` | Drains `stdout` and `stderr` up to `:max_output_bytes` (0 to 64 MiB) within `:timeout` (1 to 60,000 ms). Nonzero exit is a valid `Result.t()`; errors return zero partial bytes. |
| `Sub.stream!/2` | Command list, optional binary or `Enumerable` `:input` | Starts on first demand. Backpressures `stdout` per chunk while draining `stderr` (1 MiB default cap). Early `Enum.take/2` halt cancels and awaits cleanup; full consumption raises on nonzero exit. |
| `Sub.reduce/4` | Command list, initial accumulator, `{:cont \| :halt, acc}` reducer | Processes `stdout` chunk by chunk in a dedicated worker and returns `{:ok, %{result: result, stdout: acc, stderr: stderr}}` even on nonzero exit. |
| `Sub.spawn/3` | Absolute executable path, argv list, session options | Opens an explicit `Handle.t()` session for multi-turn `write/3`, `read/4`, `ack/3`, `stream/3`, `status/1`, `monitor/1`, `cancel/2`, `kill/2`, and `wait/2`. |
| `Sub.bind/1` + `submit/3` | Local binding from `Sub.bind/1`, command and options | Non-blocking ticket submission (`{:sub_reply, ticket, result}` or `Sub.await/2`) for callers interleaving native I/O with OTP state machines. |

## Running bounded commands and streams

`Sub.run/3` passes arguments directly to an executable without shell interpolation:

```elixir
git = System.find_executable("git")

{:ok, output} =
  Sub.run(git, ["hash-object", "--stdin"],
    input: "hello\n",
    max_input_bytes: 1_024,
    max_output_bytes: 8_192,
    timeout: 5_000
  )

{output.result.root_exit, String.trim(output.stdout), output.stderr}
```

For large files, `Sub.stream!/2` streams both `stdin` and `stdout` concurrently. It waits for downstream demand before acknowledging the previous `stdout` window to the Rust guardian:

```elixir
Sub.stream!(["gzip", "-c"], input: File.stream!("input.txt", 65_536))
|> Stream.into(File.stream!("output.gz"))
|> Stream.run()
```

Startup is bounded to the first 60 seconds (or remaining budget), while overall `:timeout` can extend up to 24 hours (`86_400_000` ms) for long pipelines. If the child exits naturally before input delivery completes, a failed write can produce `:stdin_closed` with `detail.input_error` and `detail.result`. Never replay an uncertain write.

When nonzero exit codes are part of normal operation (for example `diff` or `grep`), `Sub.reduce/4` folds `stdout` without raising:

```elixir
{:ok, output} =
  Sub.reduce(["git", "--version"], 0, fn chunk, count ->
    {:cont, count + byte_size(chunk)}
  end)

{output.stdout, output.result.root_exit}
```

## Managing explicit sessions and Independent custody

Use `Sub.spawn/3` when a single child serves multiple turns or when session lifetime should detach from the spawning Elixir process (`owner_death: :detach` within the same BEAM):

1. Launch with an absolute executable path and binary argument list.
2. Start `Sub.read/4` or `Sub.stream/3` readers on captured channels before pushing large `Sub.write/3` payloads, and advance retention with `Sub.ack/3`. Halting a `Sub.stream/3` reader detaches the view while leaving the session alive.
3. Track writes via operation IDs (`Sub.await_write/3`) and send EOF explicitly with `Sub.close_stdin/2`.
4. Stop gracefully with `Sub.cancel/2` (preserving the original grace deadline across repeat calls) or force teardown with `Sub.kill/2`. Call `Sub.forget/1` only after `Sub.wait/2` returns a result whose `cleanup` confirms the requested scope and you've read all the output you need.

For workloads that must survive a full BEAM restart or deployment, construct a client through `SubInd.Local.client()` (or `SubIndRemote` over `SubAgent`) and follow the [Independent workflow](https://github.com/nshkrdotcom/sub/blob/main/core/sub_ind_core/guides/getting-started.md), [local namespace setup](guides/independent.md), and [remote agent guide](guides/remote-agent.md).

## Operating-system containment guarantees

| Target | Containment scope | Notes |
| --- | --- | --- |
| Linux (`containment: :root`, default) | Direct child root via `pidfd` | Descendants that fork away can outlive the root; pipe drain completeness is still checked separately. |
| Linux (`containment: :group`) | Dedicated POSIX process group | Check `Sub.capabilities/0` for support. There is no silent downgrade to `:root`. A process that leaves the group leaves this scope. |
| Windows | Private Windows Job Object assigned at creation | Tracks full Job population and drains `OVERLAPPED` I/O callbacks before closing handles. `Sub.interrupt/2` returns `:unsupported_capability` on Windows pipes; send protocol-level stop frames instead. |

## Building and testing from source

Source builds target x86-64 Linux (GNU) and Windows (MSVC) using the pinned versions in `.tool-versions` and `native/rust-toolchain`. On Windows, run inside the signed development session (`scripts/dev.ps1`).

Keep the full Sub workspace intact and reference `{:sub, path: "../sub/apps/sub"}` from sibling consumers. Remote-only controllers skip Cargo and native helper installation with `config :sub, native: :none`.

```sh
cd apps/sub
mix deps.get --only test --check-locked
mix test --warnings-as-errors
```

Tests allocate isolated temporary directories. For a dedicated single-writer Cargo cache, set `CARGO_TARGET_DIR` on Linux or `SUB_DEV_CACHE_ROOT` on Windows. See [`docs/maintenance.md`](https://github.com/nshkrdotcom/sub/blob/main/docs/maintenance.md) for release packaging and artifact verification.

## License

Copyright © 2026 nshkrdotcom. Released under the [MIT License](LICENSE).
