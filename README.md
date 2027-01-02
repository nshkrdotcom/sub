<p align="center">
  <img src="assets/sub.svg" width="200" height="200" alt="Sub" />
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" alt="GitHub repository" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-64748b" alt="MIT License" /></a>
</p>

# Sub

Sub runs native programs from Elixir on Linux and Windows. Start a command that should stop with the BEAM, or keep a worker running across controller restarts. Sub can carry bounded standard I/O or leave application traffic to a socket you control.

**[Choose an execution mode](apps/sub/guides/choosing-a-mode.md)** by workload, host and communication needs.

> **Unreleased source.** Sub uses `0.2.0` across its five Mix packages and eight Rust crates. The corresponding Snakepit and SnakeBridge sources use `2.0.0`. See [development evidence](#development-evidence-through-january-1-2027) and [release status](docs/foundation.md#source-status).

## Quick start

Add `{:sub, path: "../sub/apps/sub"}` to a sibling Mix project while keeping the Sub workspace intact so Mix resolves internal cores and native Cargo inputs:

```elixir
# Stream compressed output under bounded backpressure with VM-tied Direct custody:
Sub.stream!(["gzip", "-c"], input: File.stream!("input.txt", 65_536))
|> Stream.into(File.stream!("output.gz"))
|> Stream.run()

# Fold stdout incrementally while preserving exit status and stderr on nonzero exit:
{:ok, %{result: result, stdout: byte_count, stderr: stderr}} =
  Sub.reduce(["git", "log", "--oneline"], 0, fn chunk, acc ->
    {:cont, acc + byte_size(chunk)}
  end)
```

A Rust guardian owns the native process outside the Erlang supervision tree. Linux defaults to the immediate child (`:root`) for local Direct commands. Request `containment: :group` to include descendants that stay in its process group. Windows uses a private Job Object assigned at creation. The guardian reports process exit and cleanup of the requested scope separately.

## Choose lifetime, placement and I/O

The four routes below each support three ways to handle I/O. All use the same public Mix application, `:sub`.

| Lifetime | Local | Remote via the authenticated agent |
| --- | --- | --- |
| Direct | `Sub` | `SubRemote` |
| Independent | `SubInd.Local.client/0` + `SubInd` | `SubIndRemote.client/1` + `SubInd` |

Direct ties the workload to its controller. Loss of the local VM or expiry of the remote controller lease initiates shutdown. Independent allows a new controller to reclaim the same native process under the original retention or lease policy.

In **managed** mode, send input and read captured output through Sub. For **custody-only**, close stdin at launch and discard both outputs. The guardian then needs no managed stream engine. A **hybrid** worker speaks its own application protocol while Sub captures selected output, such as stderr.

This remote hybrid example separates application traffic from the agent's control and data connections. The application authenticates its own RPC peer.

```text
Elixir host                                 Execution host

Application <========== direct RPC =======> Worker
    |                                          ^       |
    |                                  custody |       | stderr
    v                                          |       v
Controller <== mTLS control + data ==> Agent <==> Guardian
                                                  subd or subd_ind
```

See [the examples](examples/README.md) for all four routes in one BEAM.

## Protocol, backpressure and recovery

Sub reserves space for stop and progress requests even when ordinary work fills the queue.

1. **Separated control and data lanes (SP3 wire framing):** Every SP3 frame carries a fixed 128-byte header with a 48-byte trace and attempt context, binding role (`control` at generation `0`, `data` at generation `> 0`), request ID, attachment epoch, namespace, session ID, and incarnation. Each session reserves 60 ordinary slots, 3 protected progress slots, and 1 dedicated stop slot. The remote Direct guardian issues a native challenge and checks the client's pong independently of managed output demand.
2. **Credit-driven retention and cursor acknowledgments:** With `overflow: :block`, a full window stalls the producer until a reader returns credit. Acknowledge contiguous output with `Sub.ack/3` or `ack: :on_next` on a session stream. Independent takeover revokes the previous reader's delivery rights. Save a cursor per channel and handle explicit gaps if older bytes were evicted.
3. **Recovery without blind replay:** Before calling `SubInd.prepare/3`, your application must persist the recovery anchor, exact launch bytes and claim ID. If the connection drops before the start receipt arrives, a replacement controller reconciles against that launch record (continuing reconciliation while state remains ambiguous) rather than spawning a second worker against the same files or sockets. Reclaiming OS custody does not revive higher-level application RPC sessions or foreign memory handles.
4. **One-shot launch bootstrap:** Supply up to 4,096 bytes with `:bootstrap`. After taking custody, the guardian writes the record once under the original startup deadline. The child reads from the inherited descriptor named by `SUB_BOOTSTRAP_FD` on Linux or the handle named by `SUB_BOOTSTRAP_HANDLE` on Windows. This leaves stdin available for the application.

## Workspace architecture

Sub is a Blitz Elixir workspace combining one public application, four internal Elixir core packages, and eight Rust crates:

| Path | Package / Crate | Role |
| --- | --- | --- |
| `apps/sub` | `:sub` | Public Elixir application exposing `Sub`, `SubInd.Local`, `SubRemote`, and `SubIndRemote`. |
| `core/sub_core` | `:sub_core` | SP3 codec, exchange state machines, delivery receipts and the `DataLane` effect owner. |
| `core/sub_host` | `:sub_host` | Native artifact digest verification (`priv/installed-subd.json`, `priv/installed-subd_ind.json`) and host identity. |
| `core/sub_agent` | `:sub_agent` | OTP `:ssl` authenticated remote control and data transport client. |
| `core/sub_ind_core` | `:sub_ind_core` | BEAM-only Independent session controller, durable launch intent, and takeover logic (`SubInd`). |
| `native/` | `sub-core`, `sub-custody`, `sub-interaction`, `sub-wire`, `sub-guardian`, `sub-native`, `sub-independent`, `sub-agent` | `sub-core` is `no_std` and `unsafe`-free. `sub-custody` (`pidfd` / Windows Job) and `sub-interaction` are decoupled siblings; `sub-guardian` has zero dependency on the stream engine. Building `sub-native` or `sub-independent` with `--no-default-features` produces lean custody-only helpers that reject managed layouts before process creation. |
| `assets/` | SVG marks | Four identity variants (`sub.svg`, `sub-independent.svg`, `sub-remote.svg`, `sub-independent-remote.svg`). |

### Zero-Rust remote-only builds

By default, `:sub` compiles and verifies `subd` and `subd_ind` under `priv/native/` from source checkouts (or uses approved prebuilt bundles in packaged installs). BEAM nodes that only drive remote execution hosts (`SubRemote` / `SubIndRemote`) can skip the Rust toolchain and local native helpers completely:

```elixir
config :sub, native: :none
```

To force compilation from source inside a packaged dependency, set `config :sub, native: :source`.

## Development evidence (through January 1, 2027)

Recorded across x86-64 Linux (WSL) and development-signed Windows in the shared [conformance and qualification ledger](https://github.com/nshkrdotcom/docs/blob/main/snake-v2-architecture/qualification.md):

| Check | Verified behavior |
| --- | --- |
| 12-configuration product matrix | All `Direct`/`Independent` x `Local`/`Remote` x `Managed`/`Custody-only`/`Hybrid` combinations passed with Python and Rust guests on both hosts (48 total combinations). |
| Direct cross-host mTLS follow-up | All 20 Windows-target and callback combinations originally exercised over a loopback relay subsequently passed directly over mutual TLS 1.3. |
| Saturated output vs native control | With a full 1,024-byte output window, both hosts observed a fresh native challenge and matching pong before cancelling the process; held-reader resume delivered all 8 MiB cleanly. |
| Whole-controller crash & takeover | Controllers reclaimed the original Independent session and incarnation after VM halt. A separate check kept a TLS socket open after controller process death and verified that stale guest handles were refused. |
| Deterministic deadline regression (`4382d2f`) | Async reducer clock-barrier test verified deterministic timeout expiry after callback entry, worker exit, confirmed session cleanup, and lookup removal on Linux and Windows. |

## Guides and reference documentation

- [Application reference (`apps/sub`)](apps/sub/README.md)
- [Choosing an execution mode (decision guide & recipes)](apps/sub/guides/choosing-a-mode.md)
- [Getting started with Direct custody](apps/sub/guides/getting-started.md)
- [Interactive and long-lived Direct sessions](apps/sub/guides/sessions.md)
- [Local Independent custody (`subd_ind`)](apps/sub/guides/independent.md)
- [Independent crash recovery and reclamation](core/sub_ind_core/guides/recovery.md)
- [Remote agent setup and mutual TLS (`SubAgent`)](apps/sub/guides/remote-agent.md)
- [Windows Filtering Platform and WSL networking](apps/sub/guides/windows-networking.md)
- [Foundation protocol, SP3 framing, and `unsafe` audit](docs/foundation.md)
- [Operator deployment, signing, and qualification](docs/maintenance.md)

## Verification commands

Native builds use the pinned Elixir, OTP, and Rust toolchains in `.tool-versions` and `native/rust-toolchain` (on Windows, run inside the signed `scripts/dev.ps1` shell):

```sh
mix setup
mix ci
mix qualify --routine
mix qualify --platform
mix qualify --package-artifacts ABS_ARTIFACTS --package-results ABS_RESULTS
```

## License

Copyright © 2026 nshkrdotcom. Released under the [MIT License](LICENSE).
