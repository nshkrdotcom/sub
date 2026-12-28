# Remote execution with the native agent

Use an agent when the subprocess runs on a different host. The execution
host runs `sub-agent` and `subd_ind`. It needs no Erlang runtime. Keep the
agent's namespace separate from namespaces available to local clients.

Deploy the controller and agent from the same revision. During prepare and
attach, both sides check the original lease. A retained session has an
explicit null lease on the wire. Omitting the field fails validation.

A network timeout can leave a valid reservation on the host. Inspect the
original session before retrying. The [recovery guide](recovery.md) shows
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

Include `:ssl` in the controller's `extra_applications`. In the example,
replace the reserved host and address with your service. Supply absolute
paths to the client certificate, private key and CA file. The profile digest
is the lowercase 64-character SHA-256 hex string of the pinned profile.

```elixir
{:ok, _} = Application.ensure_all_started(:ssl)
host = "exec.example.org"
route = %{
  address: "192.0.2.10",
  port: 9443,
  certfile: client_cert,
  keyfile: client_key,
  cacertfile: server_ca,
  profiles: %{"worker" => profile_sha256}
}
{:ok, client} = SubInd.Client.new(route: {:agent, host}, routes: %{host => route})
```

Creating the client only validates the route. Use
`SubInd.capabilities(client, namespace_id)` to contact the configured host.

## Launch an approved profile

Use the [launch sequence](getting-started.md) with the remote client and a
profile selector in place of a local path. Match the profile's literal
argument list and containment. This example assumes Linux root scope.

```elixir
remote_opts = Keyword.put(opts, :containment, :root)
{:ok, anchor, raw} = SubInd.plan(client, namespace_id, {:profile, "worker"}, args, remote_opts)
```

Linux also supports eligible process groups with `:group`. Use `:strong`
for a Windows Job. Persist the returned anchor, exact bytes and claim ID
before preparing. Each attachment uses a dedicated TLS stream. After a lost
connection, follow [controller recovery](recovery.md) against the same
verified host ID.
