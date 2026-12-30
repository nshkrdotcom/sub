# Remote-only Independent consumer

This consumer depends on `sub_ind_remote`, `sub_agent`, `sub_ind_core` and the canonical `sub_core`. It starts OTP
TLS but contains no local Sub product, local provider, installed guardian or
native build support. `RemoteConsumer.verify/0` inspects the assembled runtime
and controller module imports. It also checks that an unbound local client
refuses before discovery. Host helpers may be present as dormant core code;
the controller cannot import them.

Normal workspace qualification checks the detached package and release
closure. The separate no-Rust gate also performs a real authenticated remote
launch from the release. Provision the execution host and approved profile
first. The controller environment must have Elixir and OTP plus the prepared
locked BEAM dependencies, and no `cargo`, `rustc` or `rustup` on PATH. It does
not download dependencies or start a server for you.

Set these process-scoped environment variables without printing credentials:

| Variable | Required input |
| --- | --- |
| `SUB_AGENT_HOST` | Authenticated DNS host identity |
| `SUB_AGENT_ADDRESS`, `SUB_AGENT_PORT` | Explicit permitted agent endpoint |
| `SUB_AGENT_CERTFILE`, `SUB_AGENT_KEYFILE`, `SUB_AGENT_CACERTFILE` | Existing local PEM paths for mutual TLS |
| `SUB_AGENT_PROFILE`, `SUB_AGENT_PROFILE_DIGEST` | Approved profile name and exact lowercase SHA-256 pin |
| `SUB_AGENT_NAMESPACE` | Provisioned namespace as 32 lowercase hex characters |
| `SUB_AGENT_ANCHOR_FILE` | Fresh path in a private directory; exclusive durable write before prepare |
| `SUB_AGENT_ARGS_JSON` | Optional JSON array of arguments, default `[]`; must match the profile |
| `SUB_AGENT_STDIN` | `pipe` (default) or `closed`; must match the pinned profile |
| `SUB_AGENT_CONTAINMENT` | `root`, `group` or `strong`, matching execution-host profile and capability |

Use a profile whose command exits successfully after EOF with both outputs
discarded. The closed variant must explicitly authorize `"stdin":"closed"`.
The ordinary pipe variant sends the normal close request and awaits the same
physical result. Both must observe successful root exit, confirmed cleanup
and complete output before forget. The saved record contains the portable
anchor, exact launch bytes, lease and original attachment ID. Keep it private;
it identifies the attempt if a later step fails. Do not rerun an uncertain START with new IDs.
No application-level exactly-once claim follows from this witness.

From the Sub root, after ordinary assembly in a provisioned build environment:

```sh
elixir scripts/qualify.exs assemble /absolute/fresh/output
```

Transfer the emitted `remote-client.tar.gz` and the separately prepared BEAM
dependencies into the no-Rust controller environment. Extract it into a fresh
directory and run from that directory, preserving the bundled relative paths:

```sh
elixir scripts/qualify.exs remote /absolute/remote-client/consumers/remote_only
```

The command builds the consumer, assembles its release, checks closure and runs
the remote operation with the supplied settings. Keep its logs and source and
artifact identities. Repeat with both profile modes and on the required
host directions. A same-host TLS success does not establish cross-host
reachability, firewall policy or the worker's separate application endpoint.
