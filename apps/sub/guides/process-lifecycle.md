# Process lifecycle

A `Sub.Contract.Handle` identifies one native session incarnation. A diagnostic
OS PID is not a handle and cannot be used to adopt or control another process.
The native owner controls launch, containment, cancellation, stream closure and
final result publication. The OTP actor manages client requests and observations.

## Wait, timeout, and cleanup

`Sub.wait/2` defaults to the immutable final result. Use `scope: :root` only when
the root exit is sufficient; descendants, stream drain and containment cleanup
may still be pending. A local wait timeout leaves the session running. A native
`deadline_ms` or `idle_timeout_ms` passed at spawn instead requests cancellation
according to the native plan. They use the native monotonic clock.

```elixir
case Sub.wait(handle, timeout: 5_000) do
  {:ok, result} ->
    # Check result.root_exit, cleanup, and output_complete? independently.
    result

  {:error, %{code: :timeout}} ->
    # Application chooses whether to keep waiting or request cancellation.
    {:ok, _} = Sub.cancel(handle)
    Sub.wait(handle, timeout: 30_000)

  {:error, error} ->
    {:error, error}
end
```

`interrupt` and `terminate` request the available graceful primitive. They can
return an unsupported capability rather than pretending a forceful kill was
graceful. `kill` requests force. `cancel` executes a bounded escalation plan
inside the native owner, so it does not require a BEAM timer to remain alive.
`cancel_plan: [kill: 0]` requests immediate forceful cancellation.

Retain final evidence until the application has recorded it and handled its
output. `Sub.forget/1` is a separate operation; it is not cancellation and it
rejects live or unconfirmed records.

## Owner and monitor

By default the calling process owns a direct session. Its death requests
termination; direct work remains bound to the original VM even with no owner.
A recoverable session defaults to detach on owner death. An explicit `owner: nil`
uses no owner-process monitor. Assign a stable supervised owner when a short-lived
request should not determine the session's lifetime.

Lifecycle monitors deliver a bounded snapshot or event, not a stream of output:

```elixir
{:ok, ref} = Sub.monitor(handle)
receive do
  {:sub, ^ref, _id, sequence, event} ->
    # Process this observation before allowing the next one.
    :ok = Sub.ack_monitor(ref, sequence)
    event
end
:ok = Sub.demonitor(ref)
```

Intermediate events can be coalesced when a monitor falls behind. Use status
and wait for the authoritative current observation and final result. A stale
snapshot is not proof of liveness. A timeout or guardian loss is not permission
to launch a second copy of an ambiguous command.
