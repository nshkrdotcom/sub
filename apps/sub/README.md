# Sub

`Sub` provides an Elixir API for native subprocess sessions. Commands use explicit
arguments and a verified native executable rather than shell interpolation. Output
is binary data, not a line-oriented text protocol.

## Installation

For a qualified published package, add the dependency in `mix.exs`:

```elixir
defp deps do
  [{:sub, "~> 0.1.0"}]
end
```

Then run `mix deps.get` and `mix compile`. A release manifest identifies the
qualified native artifacts; installation checks its target, digest and version.
There is no runtime download and no mandatory system daemon. This repository is
source development, not evidence of a published Hex release or qualified binaries.

For a local checkout, use `{:sub, path: "path/to/sub/apps/sub"}` and select
`SUB_NATIVE_MODE=source` before compiling the consuming project. Native source
builds require the pinned installed Rust host toolchain. Normal precompiled
consumers do not run the developer toolchain check. `SUB_OFFLINE=1` prevents
network artifact downloads and requests Cargo offline mode for source builds.
`mix sub.artifacts --prefetch --target TRIPLE` verifies and seeds the
content-addressed cache, including when the artifact is bundled.
`SUB_NATIVE_CACHE` selects an explicit installation cache.

## Initial local testing

A source checkout can be used as a normal path dependency before any public
package or signed distribution is available. Set `SUB_NATIVE_MODE=source` in
that consuming project's build environment, compile, and start the application
as usual. For a local `mix release` build, keep the same setting during release
assembly; the resulting release carries its native executable and does not
require Cargo at runtime. Do not set the recovery directory inside the release.

Start with default direct pipe execution and explicit argv. The `Sub.run/3`
return value includes the immutable result and captured streams. For repeated
one-shot commands, release the terminal handle when its evidence is no longer
needed:

```elixir
{:ok, result, output} = Sub.run(executable, args)
# Inspect result.root_exit, result.cleanup, result.output_complete? and output.
{:ok, handle} = Sub.lookup(result.id)
:ok = Sub.forget(handle)
```

Retained results count toward the bounded local record capacity until forgotten
or expired. `Sub.forget/1` rejects a live session or unconfirmed cleanup. Keep
recoverable terminal records when later reconciliation or replay is needed.

For initial trials use trusted executables and ordinary containment. Advanced
containment and credential transitions require the appropriate environment and
separate qualification; the library is not an isolation sandbox.

## Use

```elixir
{:ok, handle} = Sub.spawn("my-executable", ["--stdio"], stderr: :discard)
{:ok, receipt} = Sub.write(handle, <<0, 1, 255>>)
{:ok, _} = Sub.await_write(handle, receipt.op_id, 5_000)
{:ok, _} = Sub.close_stdin(handle)
{:ok, read} = Sub.read(handle, :stdout, 0)
:ok = Sub.ack(handle, :stdout, read.next_cursor)
{:ok, result} = Sub.wait(handle, timeout: 30_000)
```

Use `Sub.run/3` for bounded collection of both captured streams. If you use `spawn`,
service each captured channel or explicitly discard/merge it. Reads do not ACK
implicitly; `Sub.stream/3` supports explicit ACK or opt-in `ack: :on_next`, which
acknowledges the previous chunk when the consumer requests another. A gap is a
real missing interval and is not an empty successful read. `write` acknowledges
native admission, not that the child consumed the data. An ambiguous write should
be reconciled with `write_status` using the original operation ID and offset.

Windows drive-current-directory pseudo-variables are not inherited as ordinary
environment entries. Explicit keys containing `=` are rejected; use `cwd` to set
the working directory. `env_mode: :replace` includes only explicitly supplied
entries, including any Windows environment entries the executable requires.
Environment snapshots are limited to 4,096 entries and must fit the bounded
START control frame and the platform's native process limits. Environments with
more than 128 keys use a key/value sequence on the wire; no inherited variables
are silently dropped to fit the JSON object limit.

### Lifetimes

Default `:terminate_on_vm_exit` uses a private direct connection and does not
create recovery records, even if a state directory is configured. Owner death
normally requests termination. `detach` releases ownership but the actor retains
its direct connection. A lost direct guardian cannot be adopted by PID.

Recoverable sessions must explicitly select `lifetime: :recover` and an absolute,
private, local `state_dir` (or the configured application state directory).

```elixir
{:ok, handle} = Sub.spawn("my-executable", [],
  lifetime: :recover,
  state_dir: "/home/me/.local/state/sub",
  owner_death: :detach,
  stderr: :discard
)

# The controller can detach and a new controller can attach to this identity.
:ok = Sub.detach(handle)
{:ok, _} = Sub.attach(handle,
  state_dir: "/home/me/.local/state/sub", takeover: true)
```

On Windows choose an equivalent absolute local path with a restrictive ACL. For
restart discovery use `Sub.recover(state_dir: path)`; the library never replays
stored argv to recreate a missing child. An authenticated explicit takeover fences
the previous controller. The durable primary consumer resumes from the native ACK
cursor; duplicate delivery can occur after controller death. Downstream effects
must be made idempotent by the consumer. `cancel` followed by `wait` is the way to
stop recoverable work deliberately. Closing the BEAM alone does not request
recoverable cleanup.

## Containment and platform semantics

`Sub.capabilities/1` reports the installed runtime's probe. Requests for capabilities
that are unavailable must fail before starting the arbitrary executable. Use `:root`,
`:group` or `:strong` containment; check the actual mechanism and the cleanup result.
Linux process groups do not contain a process that deliberately escapes its group.
A delegated cgroup v2 requires an appropriate configured subtree. Windows uses
creation-time Job Object assignment and explicit child handles. An enclosing job,
service, cgroup or container can still terminate a guardian. These mechanisms are
not security sandboxes.

Pipe mode preserves independent stdout/stderr and supports a stdin half-close.
Terminal mode exposes one `:terminal` channel, resizing, and platform-specific
terminal behavior; it cannot half-close stdin. Windows exit codes remain unsigned
DWORD values; no POSIX signal is invented. Headless Windows graceful signals can
be unsupported. `kill` is forceful; `cancel` escalates in the native owner. A root
exit is not necessarily final cleanup or EOF. Check the final result's `cleanup`,
`termination_reason` and `output_complete?` fields. Local `wait` timeouts do not
stop native execution.

### Capability and resource controls

`Sub.status/1` includes the negotiated session capabilities. Use
`required_capabilities: [:independent_stderr]` to require a boolean capability,
or `required_capabilities: [containment_actual: :strong]` to require a specific
value. The native helper checks the selected mode before launching the workload.

`limits: %{memory_bytes: n, cpu_seconds: n, pids: n}` selects explicit OS limits.
On Linux, ordinary containment uses per-process address-space and CPU limits;
a process-count limit requires delegated cgroup v2 containment. On Windows the
limits apply to the Job Object. Resource samples are OS-specific; check the
available accounting fields rather than assuming the same scope or units.

On Linux, credential switching requires a privileged native helper and explicit
application configuration, for example:

```elixir
config :sub, unix_credentials: [{:unix, %{uid: 65_534, gid: 65_534}, []}]
```

Pass the exact configured tuple as `credentials:`. This does not grant privileges
or elevate the helper. An unauthorized request fails before the workload starts.
The default remains `credentials: :current` on both platforms.

On Windows, headless credential switching can use an existing primary access
token in the guardian's Windows session. An operator must explicitly allow
the source process identity (PID, decimal creation FILETIME, and user SID):

```elixir
request = {:windows, %{pid: source_pid, creation_time: source_filetime, sid: user_sid}}
Application.put_env(:sub, :windows_credentials, [request])
Sub.spawn(executable, args,
  credentials: request,
  env_mode: :replace,
  env: workload_environment)
```

The source process must still be alive, and the caller must have the OS access
rights and privileges needed to duplicate its token and call `CreateProcessAsUserW`.
No elevation, password handling, profile loading, desktop ACL modification or
cross-session handle inheritance is attempted. The caller supplies the complete
workload environment. Interactive desktop and terminal launches with an alternate
token are not supported. The suspended workload's actual token and Job Object
membership are checked before execution. Missing privileges or a different source
identity fail closed. Spawn telemetry reports the credential mode and outcome,
not the source PID, SID, token or environment. The runtime probe describes the available token mechanism;
the actual launch must also succeed with the selected token and privileges.

Terminal dimensions and echo are configured before workload execution. On
Windows, echo initialization uses a short-lived native console client outside
the workload's Job Object, so workload process-count limits still apply only
to the workload. A resize request may reach the console host asynchronously;
the child can observe the previous dimensions until the request is processed.
The terminal interrupt sends a console control byte, not a POSIX signal or an
ordinary user input write. Delivery of the byte does not guarantee that the
workload exits.

## Retention and security

Default output retention is bounded. `output: %{bytes: n, overflow: policy}` selects
`:terminate`, `:block` or `:drop_oldest`. Blocking requires consumers to keep reading
and acknowledging; quota termination may leave incomplete output. Use `forget`
only on terminal results, after any required output has been consumed.

Recoverable records contain native attachment material and captured output, which
may be sensitive. Protect the state directory and backups. Do not place it on a
network share or under application `priv`. Do not treat cleanup as secure erasure.
Never log raw arguments, environment, input, output or authentication material.
`os_pid` is diagnostic only. Same-user malicious processes and privileged local
administrators are outside the protection boundary; sandbox untrusted workloads
separately.

The initial target matrix is Linux x86-64 GNU and native Windows x86-64 MSVC;
actual target, containment, terminal, filesystem, recovery and packaging
qualification is required. macOS and the separately packaged NIF transport remain
unavailable. Explicit `transport: :nif` fails; `:auto` selects the port.

The guides in the ExDoc menu cover local setup, I/O, lifecycle, containment,
platform behavior, recovery and development. Public API documentation is in
`Sub` and the individual contract modules, such as `Sub.Contract.Handle`,
`Sub.Contract.Result`, and `Sub.Contract.Status`.

[Repository](https://github.com/nshkrdotcom/sub) · MIT license
