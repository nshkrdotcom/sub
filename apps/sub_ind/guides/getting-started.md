# Getting started with SubInd

Start with a local worker. You’ll give it a private directory, save its
launch record and then start it. For a worker on another host, use the
[remote agent guide](remote-agent.md) to choose a client and approved
profile. The steps after planning are the same.

Keep the launch record somewhere the next controller can access. A PID
alone cannot identify the installation or the original launch.

## Provision the execution host

Choose a stable, nonzero 16-byte namespace ID. Provision an empty private
directory named with the lowercase hexadecimal ID and a separate private
audit directory. Linux requires owner-only permissions (0700). Windows
requires private ACLs on a local fixed drive. Use paths from trusted
deployment configuration.

For a local installation, configure the binding before the app starts.
Here `application_priv` is the absolute path to the installed app's priv
directory. Pin the installed helper's verified digest and package version.

```elixir
config :sub_ind, :independent_namespaces, [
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
{:ok, client} = SubInd.Client.new(route: :local)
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
Use the [recovery procedure](recovery.md) before taking further action.
Never resend an uncertain start.

## Exchange data and finish

Use `SubInd.write/3` and `SubInd.await_write/3` for ordered input. Close
stdin explicitly when the program expects EOF. Drain both captured channels
concurrently if either can fill. Use `SubInd.stream/3` with `ack: :on_next`
to return credit as you consume, or use `SubInd.read/4` and `SubInd.ack/3`
to acknowledge contiguous bytes yourself. Save the cursor for each channel
and handle gaps explicitly.

Finite workloads support blocking capture for up to 24 hours. Indefinite
workloads require an explicit infinite deadline and either discarded stdout
with a bounded drop-oldest stderr tail, or full discard with blocking overflow.
Full discard reserves zero output bytes. Each session still occupies a slot.
Final retention ranges from 1 to 60,000 ms.

When the workload finishes, use `SubInd.wait/2` and verify the exit, output
completeness and cleanup scope. A wait timeout leaves the workload running.
After confirmed cleanup, `SubInd.forget/1` waits for the native settlement
record and releases the attachment. It does not erase the record or shorten
retention. To leave a running service available for a new controller, use
`SubInd.disconnect/1` instead.
