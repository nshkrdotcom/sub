# Getting started with local Independent custody

Install `:sub` to run a local Independent worker. It brings in the BEAM-only
`:sub_ind_core` controller and owns the native compiler and verified `subd_ind`
installation. Give the worker private storage, save its launch record, then
start it through the shared `SubInd` API. Remote execution uses the separate
[agent route](remote-agent.md).

Keep the launch record somewhere the next controller can access. A PID
alone cannot identify the installation or the original launch.

## Provision the execution host

Choose a stable, nonzero 16-byte namespace ID. Provision an empty private
directory named with the lowercase hexadecimal ID and a separate private
audit directory. Linux requires owner-only permissions (0700). Windows
requires private ACLs on a local fixed drive. Use paths from trusted
deployment configuration.

For a local installation, configure the binding before the app starts.
Use absolute, normalized binary paths. For a current binding,
`application_priv` must match the installed provider’s directory. In a
running release you can check it with
`Path.expand(to_string(:code.priv_dir(:sub)))`. Pin the verified
helper’s SHA-256 as 64 lowercase hexadecimal characters and set
`package_version` to the installed provider version.

```elixir
config :sub, :independent_namespaces, [
  %{
    id: namespace_id,
    path: namespace_path,
    priv: application_priv,
    package_version: "0.1.0",
    sha256: verified_helper_digest,
    mode: :current,
    audit_dir: private_audit_directory
  }
]
```

A different helper needs a new namespace for new launches. Preserve the
original installation and its manifest with a retained binding for existing
sessions. See the [operator guide](https://github.com/nshkrdotcom/sub/blob/main/docs/maintenance.md#custody-and-failure-boundaries)
for provisioning, upgrades and retirement.

## Plan and save the launch

The following example uses the configured `namespace_id`, an absolute
`executable` path and a list of binary arguments in `args`. Supply a
`persist` function that commits all three values together to durable,
access-controlled storage. It must return `:ok` only after the commit.
The launch bytes may include sensitive arguments or environment values.
Keep them out of logs.

```elixir
{:ok, client} = SubInd.Local.client()
claim = :crypto.strong_rand_bytes(16)
opts = [
  session_id: :crypto.strong_rand_bytes(16),
  operation_id: :crypto.strong_rand_bytes(16),
  deadline_ms: 60_000,
  drain_timeout_ms: 5_000,
  stdout: :capture,
  stderr: :capture,
  output: %{bytes: 262_144, overflow: :block, retention_ms: 30_000}
]

{:ok, anchor, raw} = SubInd.plan(client, namespace_id, executable, args, opts)
:ok = persist.(anchor, raw, claim)
```

The anchor identifies the intended session and installation. Save the exact
bytes returned by the plan. Rebuilding the launch later can change its
identity. If persistence fails, stop before reserving capacity.

## Prepare, connect and start

```elixir
{:ok, ^anchor} = SubInd.prepare(client, anchor, raw)
{:ok, handle} = SubInd.connect(client, anchor, attach_id: claim)
{:ok, status} = SubInd.start(handle, raw)
```

These matches illustrate a successful first launch. In a service, handle
each failure separately. A lost reply can follow a successful operation.
Use the [recovery procedure](https://github.com/nshkrdotcom/sub/blob/main/core/sub_ind_core/guides/recovery.md) before taking further action.
Never resend an uncertain start.

## Exchange data and finish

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
Use `SubInd.stream/3` with `ack: :on_next`
to return credit as you consume, or use `SubInd.read/4` and `SubInd.ack/3`
to acknowledge contiguous bytes yourself. Save the cursor for each channel
and handle gaps explicitly.

Set `deadline_ms` to a finite budget of up to 24 hours or explicitly use
`:infinity` for an indefinite service. Choose the overflow policy for the
selected streams. Blocking capture needs a reader that keeps returning
credit. A drop-oldest tail lets a service keep logging during a disconnect
at the cost of older bytes. Full discard reserves zero output bytes.
Each session still occupies a slot. Final retention ranges from 1 to 60,000 ms.

To stop a running worker, follow the [shutdown sequence](https://github.com/nshkrdotcom/sub/blob/main/core/sub_ind_core/guides/recovery.md#stop-a-running-worker).
When the workload finishes, use `SubInd.wait/2` and verify the exit, output
completeness and cleanup scope. A wait timeout leaves the workload running.
After confirmed cleanup, `SubInd.forget/1` waits for the native settlement
record and releases the attachment. It does not erase the record or shorten
retention. To leave a running service available for a new controller, use
`SubInd.disconnect/1` instead.

## Choose interaction independently of custody

Use `stdin: :closed, stdout: :discard, stderr: :discard` for a service with
its own application channel. The guardian owns the workload and native
cleanup but allocates no managed reader, writer or output drain. Null child
bindings still establish EOF and discard. A zero-byte output reservation
never removes the native custody charge.

For diagnostics over the guardian while application RPC stays external,
select `stdin: :closed, stdout: :discard, stderr: :capture` with a positive
output byte limit. Use `overflow: :drop_oldest` if the worker must keep
writing when no controller is attached. The application is responsible
for authenticating its own endpoint and fencing stale callers independently
of an Independent attachment. Sub never interprets a write receipt as
application acceptance.

Use `bootstrap: bytes` for a cooperating worker that reads a one-shot record
of up to 4,096 bytes from the inherited bootstrap descriptor or handle.
This works with closed stdin. Protect the saved launch bytes as sensitive data.

If the worker instead reads startup instructions from stdin, keep `stdin: :pipe`, save the
original write operation ID and interval, await its write evidence, then
explicitly close stdin. Disconnect does not close input. Lost write or close
replies require reconciliation of that same operation.

## Migrate an existing local controller

Add the `:sub` dependency, use `SubInd.Local.client()` instead of the
removed implicit-local constructor or `route: :local` form, and
move `:independent_namespaces` configuration to `:sub`. The optional
host default remains `config :sub_ind_core, :host_id, "local"`; an explicit
`SubInd.Local.client(host_id: host)` overrides it. No other constructor option
is accepted.

Current bindings point at the provider's own `priv` and package version.
Retained bindings explicitly preserve their original verified installation,
version, binary digest and generation. Do not rename pins, move a live
helper, rewrite an anchor, delete a namespace or replay uncertain START.
A missing package is an installation error. An unbound, unavailable or
incomplete local provider produces `:unsupported_capability` at `:route`
before admission or discovery. A bound provider can subsequently report a
specific artifact or namespace error. No path falls back to another host.
