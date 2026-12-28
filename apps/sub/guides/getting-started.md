# Getting started with Direct

Open IEx with `iex -S mix` in a project that depends on Sub. Run the
examples in order. They use Git on Linux or Windows and require a trusted
PATH. Sub passes each argument directly to the executable.

For a small response you can [capture the result](#capture-a-small-result).
For a worker that accepts multiple messages, see [two-way I/O](#send-two-pieces-and-then-eof).

## Stream a command

```elixir
version = Sub.stream!(["git", "--version"]) |> Enum.join()
hash = Sub.stream!(["git", "hash-object", "--stdin"], input: ["hello", "\n"]) |> Enum.join()
IO.inspect({version, hash})
```

Use `Enum.join/1` for small answers. To hash a large file, pass
`input: File.stream!("input.bin", 65_536)`. For large **output**, pipe the
command into `Stream.into(File.stream!("output.bin")) |> Stream.run()`.
Chunks can split lines and characters. A file can contain partial output if
the command fails. Use a temporary file and rename it on success when needed.

A bare executable name uses the caller's PATH. The command runs once, on first
demand. A second enumeration raises. Keep consumption in one process.
Taking an item and stopping cancels the command and waits for cleanup.
Nonzero exit raises with the final result and stderr in the exception's
`detail`. The defaults are 60 seconds including consumption and 1 MiB of
stderr, adjustable with `timeout:` and `max_stderr_bytes:`.
The timeout can extend to 24 hours. Startup gets at most 60 seconds of that
budget. Suspending and halting before first demand starts no child. If your
sink raises, Sub waits for settlement and preserves that exception.

A program can exit successfully without reading all input. If a write fails
on natural exit, inspect `detail.result` and `detail.input_error` on the
`:stdin_closed` error. An uncertain write may have reached the child. Never
replay it on the assumption that a successful exit proves delivery.

Use a bare name or an absolute path with `Sub.stream!/2` and `Sub.reduce/4`.
For `Sub.run/3` and `Sub.spawn/3`, supply the absolute path yourself. A relative
path such as `./tool` fails validation. Use `Sub.stream/3` to read an existing
session. Halting that reader leaves the session under its owner’s control.

If cleanup returns an error with `detail.handle`, use that handle to check the
original session. For example, after a failed forget, call `Sub.wait/1` and
check the cleanup result before retrying `Sub.forget/1`. Starting the command
again could repeat its effects.

## Keep the exit status and stderr

```elixir
{:ok, output} =
  Sub.reduce(["git", "--version"], 0, fn chunk, bytes ->
    {:cont, bytes + byte_size(chunk)}
  end)
IO.inspect({output.stdout, output.stderr, output.result.root_exit})
```

The reducer runs in the stdout worker. Return `{:halt, partial}` to cancel.
After confirmed cleanup the error has code `:consumer_halted` with
`detail.stdout` and `detail.result`. On uncertain cleanup preserve the
returned handle for reconciliation. Forced stops can terminate a blocked
worker without executing its finalizers. Keep critical resources in the
calling process.

## Capture a small result

```elixir
git = System.find_executable("git") || raise "Install Git first"
limits = [max_input_bytes: 0, max_output_bytes: 8192, timeout: 10_000]
{:ok, %{stdout: version, stderr: "", result: result}} = Sub.run(git, ["--version"], limits)
IO.puts(version)
{:ok, %{result: rejected, stderr: diagnostic}} = Sub.run(git, ["--invalid-sub-option"], limits)
IO.inspect({rejected.root_exit, diagnostic})
```

A completed run can have a nonzero exit. Omitted input closes stdin. Run drains
both pipes concurrently under one output cap and retires the session on confirmed
cleanup. On an error with retry set to `:reconcile`, preserve the returned
identity and any handle for inspection. Never retry a command blindly.

## Read more than the output window

Compare two scratch files. Git exits 1 when they differ. Here we only count
patch bytes and deliberately discard diagnostics. If diagnostics matter, drain
them concurrently as in the next example.

```elixir
dir = Path.join(System.tmp_dir!(), "sub-" <> Base.encode16(:crypto.strong_rand_bytes(12)))
File.mkdir!(dir)
try do
  File.write!(Path.join(dir, "before"), "")
  File.write!(Path.join(dir, "after"), String.duplicate("hello\n", 30_000))
  args = ["diff", "--no-index", "--no-color", "--no-ext-diff", "before", "after"]
  window = %{bytes: 65_536, overflow: :block, retention_ms: 60_000}
  {:ok, h} = Sub.spawn(git, args, cwd: dir, stderr: :discard, output: window, deadline_ms: 15_000)
  {:ok, _} = Sub.close_stdin(h)
  stream = Sub.stream(h, :stdout, ack: :on_next, timeout: 10_000)
  [%{data: preview, gap: nil}] = Enum.take(stream, 1)
  IO.inspect(byte_size(preview), label: "preview bytes")
  count = Enum.reduce(stream, 0, fn
    %{gap: nil, data: bytes}, n -> n + byte_size(bytes)
    %{gap: gap}, _ -> raise "missing bytes at #{inspect(gap)}"
    {:error, error}, _ -> raise error
  end)
  {:ok, %{cleanup: {:confirmed, _}, output_complete?: true} = diff} = Sub.wait(h)
  :ok = Sub.forget(h)
  IO.inspect({count, diff.root_exit})
after
  File.rm_rf!(dir)
end
```

Asking for the next item acknowledges the previous one. Taking one item leaves
it retained. The second traversal starts at zero on the same session, so the
count includes that prefix once. After advancing credit, resume from your saved
next cursor. Halting the view leaves the command running.

## Send two pieces and then EOF

Git prints the object ID only after the input ends. No object is stored.
The two tiny writes fit in the pipe. For a child that produces substantial
stdout before consuming input, start **both** readers before writing.

```elixir
{:ok, h} = Sub.spawn(git, ["hash-object", "--stdin"], deadline_ms: 15_000)
drain = fn channel ->
  Sub.stream(h, channel, ack: :on_next, timeout: 10_000)
  |> Enum.map(fn
    %{gap: nil, data: bytes} -> bytes
    %{gap: gap} -> raise "missing bytes at #{inspect(gap)}"
    {:error, error} -> raise error
  end)
  |> IO.iodata_to_binary()
end
errors = Task.async(fn -> drain.(:stderr) end)
for {piece, offset} <- [{"hello", 0}, {"\n", 5}] do
  {:ok, receipt} = Sub.write(h, piece, expected_offset: offset)
  {:ok, %{state: :written}} = Sub.await_write(h, receipt.op_id, 10_000)
end
{:ok, _} = Sub.close_stdin(h)
hash = drain.(:stdout)
"" = Task.await(errors, 10_000)
{:ok, %{cleanup: {:confirmed, _}, output_complete?: true} = final} = Sub.wait(h)
:ok = Sub.forget(h)
IO.inspect({hash, final.root_exit})
```

A written receipt proves pipe delivery. The hash is the application's response.
This example collects only a known small answer. Use an incremental reducer for
unbounded output. These examples match expected success in IEx and set child
deadlines. In a service, on early abandonment request `Sub.cancel/1`, keep
draining, inspect `Sub.wait/2` and forget only after confirmed cleanup. A wait
timeout alone leaves the session alive. See the [Direct README](../README.md)
for retention, reconciliation and owner loss.
