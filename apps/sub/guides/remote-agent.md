# Remote execution with the native agent

Use an agent when the subprocess runs on a different host. The execution
host runs `sub-agent` with separately pinned `subd` and/or `subd_ind` helpers. It needs no Erlang runtime. Keep the
agent's namespace separate from namespaces available to local clients.

Deploy the controller and agent from the same revision. For Independent prepare and
attach, both sides check the original lease. A retained session has an
explicit null lease on the wire. Omitting the field fails validation.

A network timeout can leave a valid reservation on the host. Inspect the
original session before retrying. The [recovery guide](https://github.com/nshkrdotcom/sub/blob/main/core/sub_ind_core/guides/recovery.md) shows
how to compare the saved launch and current attachment.

## Configure the host

Follow the [native agent deployment instructions](https://github.com/nshkrdotcom/sub/blob/main/docs/maintenance.md#native-agent)
to install verified binaries, private storage and a service identity. Pin
the exact bytes of each approved profile and restrict the executable,
arguments and containment. The agent runs trusted programs with its service
identity. It does not provide a sandbox.

Use separate physical mutual TLS 1.3 listeners with ALPN `sub-agent-control/2`
and `sub-agent-data/2`. The server certificate must cover the independent
`server_name` identity. Configure numeric control/data routes and authorize the
client certificate fingerprint on the host. Neither role accepts the other
role or any agent1/SP2 message.
Keep private keys and native IPC credentials on their respective hosts.

If the execution host runs Windows, follow the
[Windows agent networking guide](windows-networking.md) before testing
from a second machine or a WSL guest.

## Configure the controller

The `:sub` application starts OTP SSL as a runtime dependency. Remote-only controllers that never run local helpers can set `config :sub, native: :none` (or `SUB_NATIVE_MODE=none`) to skip Rust compilation and native artifact bundling. In the example,
replace the reserved host and address with your service. Supply absolute
paths to the client certificate, private key and CA file. The profile digest
is the lowercase 64-character SHA-256 hex string of the pinned profile.

```elixir
host = "exec.example.org"
route = %{
  address: "192.0.2.10",
  port: 9443,
  data_address: "192.0.2.10",
  data_port: 9444,
  server_name: "exec.example.org",
  certfile: client_cert,
  keyfile: client_key,
  cacertfile: server_ca,
  profiles: %{"worker" => profile_sha256}
}
{:ok, client} = SubIndRemote.client(route: {:agent, host}, routes: %{host => route})
```

Creating the client validates the route locally. On a fresh namespace, the
first authorized plan establishes the generation. Use
`SubInd.capabilities(client, namespace_id)` once that generation exists.
An empty directory alone cannot serve an inventory request.

## Launch an approved profile

Use the [launch sequence](https://github.com/nshkrdotcom/sub/blob/main/core/sub_ind_core/guides/getting-started.md) with the remote client and a
profile selector in place of a local path. Match the profile's literal
argument list and containment. This example assumes Linux root scope.

```elixir
remote_opts = Keyword.put(opts, :containment, :root)
{:ok, anchor, raw} = SubInd.plan(client, namespace_id, {:profile, "worker"}, args, remote_opts)
```

Linux also supports eligible process groups with `:group`. Use `:strong`
for a Windows Job. Persist the returned anchor, exact bytes and claim ID
before preparing. Each attachment uses a dedicated TLS stream. After a lost
connection, follow [controller recovery](https://github.com/nshkrdotcom/sub/blob/main/core/sub_ind_core/guides/recovery.md) against the same
verified host ID.

## Authorize input at launch

An approved profile may omit `stdin` for the existing pipe policy, or set it
to the JSON string `"pipe"` or `"closed"`. Null, unknown values and duplicate
fields are rejected. Add `"stdin": "closed"` to a separately reviewed service
profile and pin the SHA-256 of that exact updated file. A caller flag cannot
broaden profile authority.

For a service that expects EOF immediately, request `stdin: :closed` with
that closed profile. For an external-only service also set `stdout: :discard`,
`stderr: :discard`, and `output: %{bytes: 0, overflow: :block, retention_ms: 1000}`.
Keep the required deadline, drain limit, containment, session and operation IDs.
The absence of captured streams removes managed drain, not custody or leases.

Omitted or explicit `stdin: :pipe` preserves the original PLAN key set.
Closed stdin is encoded explicitly and checked against the authorized profile
before reservation, against the exact saved START bytes during prepare, and
again at the native start boundary. The controller validates the returned raw
spec against the requested layout and limits. A legacy peer that drops closed
input fails that check. A legacy pipe-only profile refuses closed input.
Changing a profile creates a new pin; it does not rewrite a live session's
original authority.

Closed at launch, an explicit later close barrier, and disconnect are distinct.
A surviving Independent pipe is not closed automatically on detach. For a
one-use bootstrap, preserve its write operation ID and exact prefix, observe
write completion, then close explicitly. Application traffic can use another
channel, but Sub attachment takeover cannot authenticate or fence that channel
on the application's behalf.

## Direct custody

Grant `direct` separately from Independent rights. Each profile has a closed
`direct` policy: helper `variant`, `lease_ms`, allowed stdin/stdout/stderr and
overflow lists, output and retention ceilings, workload/idle permissions and
exact cancel plans. The host's `direct_helpers` table pins each configured
standalone `subd` executable by absolute path and SHA-256. Profile pins cover
all these decisions. The agent never launches an inline copy of itself as a
custody engine.

```elixir
{:ok, direct} = SubRemote.client(route: {:agent, host}, routes: %{host => route})
{:ok, ticket} = SubRemote.spawn_async(direct, namespace_id, "worker", args,
  timeout: 5000, stdin: :closed, stdout: :discard, stderr: :capture,
  deadline_ms: 60_000, cancel_plan: [kill: 0],
  output: %{bytes: 65_536, overflow: :block, retention_ms: 30_000})
{:ok, handle} = SubRemote.await(ticket, 5000)
{:ok, status} = Sub.status(handle)
{:ok, final} = SubRemote.wait(handle, timeout: 60_000)
:ok = SubRemote.forget(handle)
```

`spawn/5` waits for the same admitted operation. `run/5` uses the common bounded
Direct collector and requires `timeout`, `max_input_bytes` and
`max_output_bytes`, as local `Sub.run/3` does. It uses managed stdin/stdout/stderr
and the profile must authorize those selections. The returned Remote Direct
handle works with the complete `Sub` API and the corresponding `SubRemote`
facades, including asynchronous bind/submit/await, write reconciliation,
cursors/ACKs, monitors, wait, monotone stop and forget. Custody-only
closed/discard/discard and hybrid diagnostic/application arrangements use the
same acquisition and handle; they do not allocate managed resources they did
not select. Executable, cwd and environment remain profile-owned.

The standalone native owner issues unpredictable CHALLENGE records. Only the
original controller replies on protected control PING/PONG. A successful first
proof is required before any OS create. Later challenges use the original
native lease end; duplicate proof does not extend it, and a late OS create is
committed to its original owner and cleaned up under that expired authority.
The default lease is five seconds; profiles may choose 1–60 seconds. Data
traffic cannot renew authority. Lease expiry, parent loss and control loss
initiate native cleanup; the original reader may still consume cleanup-only
evidence. A timeout is not evidence that the process or its scope ceased.

The control and managed data paths have independent capacities. Managed DATA
association uses the same leaf fingerprint, authorized principal/profile,
namespace/session/incarnation, control epoch and one-use generation binding.
Retiring and unresolved data resources remain charged; late EOF from an old
lane cannot unbind its successor. Local lookup is restricted to the original
controller actor. Remote Direct has no takeover, durable reservation catalog
or automatic retry that creates a second workload.
