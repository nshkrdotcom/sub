# Getting started with SubInd

Choose the execution host explicitly. For a local worker install
[Sub with its local helper](https://github.com/nshkrdotcom/sub/blob/main/apps/sub_ind/guides/getting-started.md)
and construct `SubInd.Local.client()`. For a remote worker configure
[an authenticated agent route](https://github.com/nshkrdotcom/sub/blob/main/apps/sub_ind_remote/guides/remote-agent.md) with a pinned approved profile
and construct `SubIndRemote.client(route: {:agent, host}, routes: routes)`.
Both routes use one `SubInd` controller runtime and the same recovery API.

The remote-only controller installs without Cargo, Rust, native source or a
local helper. The local provider owns its native build, manifest, namespace
bindings and local IPC. A client never discovers a provider or switches hosts.

## Plan and preserve the original intent

This example assumes a configured remote `client`, an authorized
`namespace_id` (a nonzero 16-byte binary), a pinned `worker` profile accepting
`args`, and Linux root
scope. On Windows use the profile's approved `:strong` scope. Supply `persist`
to durably commit all three values together in access-controlled storage.
The exact raw bytes may include sensitive environment or argument values.

```elixir
claim = :crypto.strong_rand_bytes(16)
opts = [
  session_id: :crypto.strong_rand_bytes(16),
  operation_id: :crypto.strong_rand_bytes(16),
  deadline_ms: 60_000,
  drain_timeout_ms: 5_000,
  containment: :root,
  stdin: :pipe,
  stdout: :capture,
  stderr: :capture,
  output: %{bytes: 262_144, overflow: :block, retention_ms: 30_000}
]
{:ok, anchor, raw} = SubInd.plan(client, namespace_id, {:profile, "worker"}, args, opts)
:ok = persist.(anchor, raw, claim)
{:ok, ^anchor} = SubInd.prepare(client, anchor, raw)
{:ok, handle} = SubInd.connect(client, anchor, attach_id: claim)
{:ok, status} = SubInd.start(handle, raw)
```

These matches illustrate a successful first launch. Handle each error at its
own boundary. If persistence fails, stop before preparing. If a reply is
lost after an effect may have occurred, preserve the plan and
[reconcile the original session](recovery.md). Rebuilding bytes or selecting
a new route does not establish that the original launch never occurred.

Connect promptly after preparation. The initial claim window defaults to
10 seconds. Set `claim_ms` between 100 and 30,000 milliseconds in the plan
if needed. A disconnected worker’s lease is a separate policy.

## Exchange data and settle

For piped input, give each write a fresh 16-byte operation ID and the
expected byte offset. The first write to an empty pipe starts at offset zero.

```elixir
op = :crypto.strong_rand_bytes(16)
{:ok, _} = SubInd.write(handle, "hello\n", op_id: op, expected_offset: 0)
{:ok, %{state: :written, written_bytes: 6}} = SubInd.await_write(handle, op, 5_000)
```

The next offset is six. A successful write only confirms delivery to the
pipe. If a reply is lost, reconcile the original ID with `SubInd.write_status/2`
before deciding what to do. An absent receipt cannot establish whether the
worker consumed the input. Call `SubInd.close_stdin(handle)` when the
program expects EOF.

Drain both captured channels concurrently if either can fill.
`SubInd.stream/3` yields read values and acknowledges the
preceding item on subsequent demand with `ack: :on_next`. Manual read/ACK
keeps acknowledgement authority with the caller. Handle gaps and truncation.

A closed-input profile can start a service with `stdin: :closed`. With both
outputs discarded, no managed stream engine or drain is required; custody,
lease, stop and cleanup still apply. Captured diagnostics can coexist with an
external application channel. Authenticate and fence that channel separately.
Disconnect never implicitly closes a pipe selected for a surviving workload.

To stop a running service, follow the [shutdown sequence](recovery.md#stop-a-running-worker).
After `SubInd.wait/2`, check root status, output completeness and cleanup
scope separately. A wait timeout leaves the workload running. After confirmed
cleanup, `SubInd.forget/1` waits for durable native settlement and releases the
local attachment; retained native records and bytes have their own lifetimes.
Use `SubInd.disconnect/1` to leave a service for an authorized successor.
