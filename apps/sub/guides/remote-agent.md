# Remote execution with the native agent

Use an agent when the subprocess runs on a different host. The execution
host runs `sub-agent` and adds `subd_ind` for Independent custody. It needs no Erlang runtime. Keep the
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

Use mutual TLS 1.3 with ALPN `sub-agent/1`. The server certificate must
cover the stable DNS host ID. Authorize the client certificate on the host.
Keep private keys and native IPC credentials on their respective hosts.

If the execution host runs Windows, follow the
[Windows agent networking guide](windows-networking.md) before testing
from a second machine or a WSL guest.

## Configure the controller

The `:sub` application starts OTP SSL as a runtime dependency. Remote-only controllers that never run local helpers can set `config :sub, native: false` (or `SUB_NATIVE_MODE=none`) to skip Rust compilation and native artifact bundling. In the example,
replace the reserved host and address with your service. Supply absolute
paths to the client certificate, private key and CA file. The profile digest
is the lowercase 64-character SHA-256 hex string of the pinned profile.

```elixir
host = "exec.example.org"
route = %{
  address: "192.0.2.10",
  port: 9443,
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

Grant `direct` separately from Independent launch and attachment rights. Pin
the executable and profile, select `"stdin":"closed"`, and allow the exact
argument vector. A Direct-only agent may set `namespaces` to an empty object
and grant specific namespace IDs in the client access list. A mixed agent
also checks the installation principal and retirement state.

After mTLS and profile verification the agent starts a private copy of itself
in guardian mode. The guardian requires an unpredictable 32-byte challenge
echo before acquisition and requests another one a second after each echo.
Each echo has a five-second host monotonic deadline. Loss of the pipe, stale
echo or expiry withdraws authority and drives force and wait. This bounds
authorization, not OS cleanup time. The guardian owns expiry even if the
gateway stalls. There is no takeover, catalog entry or launch retry.

Construct a separate Direct client with `SubRemote.client(route_options)`. Use `SubRemote.run(client, namespace_id, profile_id, args)`. Output is bounded
to 64 KiB total, with termination on overflow and a two-second drain budget.
Check the native result's cleanup, output completeness and root exit separately.
For interactive streams, durable claims or recovery use Independent custody.
