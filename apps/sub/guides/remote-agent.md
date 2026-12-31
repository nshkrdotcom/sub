# Remote execution with the native agent

Use an agent when the subprocess runs on a different host. The execution
host runs `sub-agent`, a separately configured `subd` for Direct custody, and
`subd_ind` for Independent custody. It needs no Erlang runtime. Keep the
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

Use physically separate TLS 1.3 control and data listeners with ALPN
`sub-agent-control/2` and `sub-agent-data/2`. Pin numeric network addresses
separately from `server_name`, the independently verified certificate identity.
Authorize the exact client certificate fingerprint on the host.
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

Grant `direct` separately from Independent rights. Configure `direct_guardian`
as the immutable, verified standalone `subd` path and SHA-256. The agent does
not run a private copy of itself and does not contain the workload engine.
A Direct-only host can keep `namespaces` empty while granting explicit
namespace IDs in each client's access policy. A mixed host also checks the
original installation principal and retirement state.

An approved profile must include an explicit `direct` policy. Omission grants
no Direct launch. Its `lease_ms` is 1,000–60,000; permitted `stdout`, `stderr`
and `overflow` selections, maximum output/retention bounds, exact cancellation
plans and `allow_unbounded_workload` constrain the public request. `stdin`
remains the profile's exact pipe/closed selection. Set `allow_bootstrap: true`
only on profiles approved to receive the bounded inherited bootstrap. The
caller cannot replace the profile's executable, cwd, environment or argv.
A new profile is a new pin and never rewrites an old workload's authority.

```elixir
{:ok, client} = SubRemote.client(route: {:agent, host}, routes: %{host => route})
{:ok, ticket} = SubRemote.spawn_async(client, namespace_id, "worker", args,
  deadline: original_absolute_end,
  stdin: :pipe, stdout: :capture, stderr: :capture,
  containment: :group,
  output: %{bytes: 262_144, overflow: :block, retention_ms: 60_000})
{:ok, handle} = SubRemote.await(ticket, 5000)
{:ok, binding} = SubRemote.bind(handle)
{:ok, write_ticket} = SubRemote.submit(binding,
  {:write, "request", [op_id: operation_id, expected_offset: 0]},
  deadline: original_write_end)
{:ok, receipt} = SubRemote.await(write_ticket, 5000)
```

`spawn/5`, `spawn_async/5` and `run/5` share the ordinary Direct Session,
handle and collectors. All existing `Sub` operations accept the returned
Remote Direct handle; `SubRemote` exports the same delegating handle facade.
Status, observation, input, output, monitors, bind/submit/await, interruption,
cancellation, kill, root/final waits and forget retain their original contracts.
The handle contains host/mode identity and no credential or private route.
`lookup/3` only locates the original actor in the current VM. Control loss
never reconnects or recreates a Remote Direct workload.

For collected output, choose explicit limits through the common collector:

```elixir
{:ok, result} = SubRemote.run(client, namespace_id, "worker", args,
  deadline: original_absolute_end, max_input_bytes: 4096,
  input: input_bytes, max_output_bytes: 1_048_576)
```

Use either an original absolute `deadline` or a relative `timeout` (at most
60,000 ms), and provide both byte limits. The collector selects managed pipe
input and bounded captured stdout/stderr; the profile must authorize them.
Custody-only uses `spawn` with closed stdin, discarded outputs and zero output
bytes. Hybrid layouts use the same spawn API with only the selected diagnostic
captures. A separate application channel receives no Sub authority implicitly.

The standalone native owner creates the first unpredictable challenge and
requires its actual client's PING before creating the Root. Each challenge,
PONG and conditional UNBIND has protected control capacity. The selected
cadence is the smaller of 1,000 ms and one third of the lease. A fresh matching
response accepted before the original end extends authority once. A duplicate
returns remaining time from that same end; it cannot extend authority. Data
traffic and agent-side liveness cannot synthesize proof. Agent death, control
EOF or original lease expiry trigger the original native stop/wait owner.
A Root returned late from the indivisible OS create remains owned and is
stopped. Scope cleanup and actual data/pipe retirement are separate receipts.

The data channel uses its own mTLS socket and exact one-use association to the
control attachment epoch, data generation, original IDs and certificate
fingerprint. Closing an old data generation cannot unbind its successor.
Managed data pressure cannot spend protected control capacity. These source
contracts require the native target and two-host qualification receipts;
constructing a client or passing a pure lease test does not establish them.
