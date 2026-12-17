# I/O and backpressure

## Binary streams

Pipe sessions expose independent binary stdout and stderr and ordered stdin.
Reads use byte cursors per channel, not lines or character offsets. If a child
emits large amounts of stderr, reading only stdout does not keep the session
below its output quota. Drain both channels, merge stderr into stdout, or
explicitly discard it according to the application's needs.

For a trusted executable that reads input until EOF and writes it to stdout,
this pattern is suitable for small exchanges with stderr discarded:

```elixir
{:ok, h} = Sub.spawn(executable, args, stderr: :discard)
bytes = <<0, 1, 255>>
{:ok, receipt} = Sub.write(h, bytes)
{:ok, status} = Sub.await_write(h, receipt.op_id, 5_000)
:written = status.state
true = status.written_bytes == byte_size(bytes)
{:ok, _} = Sub.close_stdin(h)

Sub.stream(h, :stdout, ack: :on_next)
|> Enum.each(fn
  %{gap: nil, data: data} -> IO.binwrite(data)
  %{gap: gap} -> raise "output gap: #{inspect(gap)}"
  {:error, error} -> raise error
end)

{:ok, final} = Sub.wait(h, timeout: 30_000)
{:confirmed, _} = final.cleanup
:ok = Sub.forget(h)
```

For a large exchange, schedule reading and writing concurrently so that neither
side waits for a full pipe to drain. Use `Sub.read/4` and explicit ACK when
application processing must complete before bytes can be reclaimed. `:on_next`
acknowledges the previous chunk only when enumeration requests another; early
termination can leave the last delivered chunk unacknowledged. Abandoning a
stream does not implicitly cancel a process. An EOF notification is not a gap.

Write acceptance means that the native owner reserved the input bytes, not that
the child consumed them. Inspect `written_bytes` and the terminal write state.
An ordered `close_stdin` follows accepted writes; a terminal session cannot
half-close stdin. On an ambiguous write use the original operation ID with
`Sub.write_status/2`. Do not generate a new operation ID and resend the same
payload blindly.

## Output policy

`output: %{bytes: n, overflow: policy}` controls bounded retained output:

| Policy | Behavior |
| --- | --- |
| `:terminate` | Cancels on output quota pressure; output may be incomplete. |
| `:block` | Backpressures the child until the consumer ACKs retained data. |
| `:drop_oldest` | Drops old bytes and reports explicit gaps. |

A gap identifies a missing byte interval; decide whether the application can
proceed before moving past it. ACK only delivered contiguous cursors. A
recoverable ACK is a native durable operation and is not interchangeable with
an application database transaction. Consumers must account for duplicates on
reconnect if downstream processing and ACK cannot be atomic.

`Sub.run/3` also has an independent shared collection limit (default 16 MiB),
which bounds the output accumulated by the caller. It can return exactly that
many bytes if both captured streams then end. Additional data requests
cancellation and returns a typed quota error with the handle and partial
output. On an ACK failure the partial output may include a delivered but
unconfirmed suffix; reconcile the native acknowledged cursor before resuming.
