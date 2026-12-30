<p align="center">
  <img src="assets/sub_remote.svg" width="200" height="200" alt="SubRemote" />
</p>
<p align="center">
  <a href="https://github.com/nshkrdotcom/sub"><img src="https://img.shields.io/badge/GitHub-sub-30363d?logo=github" alt="GitHub repository" /></a>
  <a href="#license"><img src="https://img.shields.io/badge/license-MIT-64748b" alt="MIT License" /></a>
</p>

# SubRemote

Run approved commands under renewable host authority. Install `:sub_remote` from `apps/sub_remote`. The controller needs OTP TLS and no Rust toolchain.

## Select a route explicitly

A remote client needs an authenticated agent route. The execution host runs
`sub-agent` and, for Independent custody, `subd_ind`. It needs no Erlang runtime.
The controller starts OTP SSL through its application dependencies.
Supply absolute paths to the client certificate, key and CA file, plus the
lowercase SHA-256 hex digest of the approved profile. Replace the example
host and address with your agent’s DNS identity and reachable address.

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
{:ok, client} = SubRemote.client(route: {:agent, host}, routes: %{host => route})
```

## Direct command

```elixir
{:ok, result} = SubRemote.run(client, namespace_id, "worker", ["report"])
%{root_exit: {_, 0}, cleanup: {:confirmed, _}, output_complete?: true} = result.result
IO.binwrite(result.stdout)
```

Grant the separate `direct` right only to authorized clients. The profile must
require closed stdin and allow the exact arguments. The two captured streams
share 64 KiB. Overflow forces termination. The calling process renews host
authority until exit. Run in a supervised task if cancellation is needed.
A missing reply leaves the outcome uncertain. Never retry automatically.
See [guardian lifetime](https://github.com/nshkrdotcom/sub/blob/main/apps/sub_ind_remote/guides/remote-agent.md#direct-custody).

## License

Copyright © 2026 nshkrdotcom. Released under the [MIT License](LICENSE).
