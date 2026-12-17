# Getting started

## Use the checkout in an application

The base package is the independent Mix project at `apps/sub`. It installs a
native executable at compile time. The independent NIF companion is not needed.
For source-based local integration, add a path dependency to the consuming
project:

```elixir
defp deps do
  [{:sub, path: "../sub/apps/sub"}]
end
```

Adjust the path relative to that project's `mix.exs`. Use the native toolchain
for the platform running the BEAM: Elixir 1.20.5, OTP 29.1.2, Rust 1.98.0.
On Linux, from the consuming project:

```sh
export SUB_NATIVE_MODE=source
mix deps.get
mix compile
iex -S mix
```

On native Windows PowerShell:

```powershell
$env:SUB_NATIVE_MODE = 'source'
mix deps.get
mix compile
iex -S mix
```

The setting is a build-time choice. For an already assembled release, do not
install Rust or set up Mix on the runtime host just to use Sub. A production
release built from this dependency contains its installed native executable.
Keep application recovery storage outside the release directory.

## Verify basic execution

Probe the installed runtime with `Sub.capabilities/0`. Choose a trusted local
executable that supports the requested I/O mode. On Linux, for example:

```elixir
{:ok, final, output} = Sub.run("/bin/echo", ["hello"])
{:code, 0} = final.root_exit
{:confirmed, _} = final.cleanup
true = final.output_complete?
"hello\n" = output.stdout
{:ok, handle} = Sub.lookup(final.id)
:ok = Sub.forget(handle)
```

On Windows, the standard sort executable can read a file directly, with no
shell or script interpreter. For example:

```elixir
sort = Path.join(System.fetch_env!("SystemRoot"), "System32/sort.exe")
name = Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)
path = Path.join(System.tmp_dir!(), "sub example #{name}.txt")
File.write!(path, "zeta\r\nalpha\r\n", [:exclusive])

try do
  {:ok, final, output} = Sub.run(sort, [path])
  {:windows_code, 0} = final.root_exit
  {:confirmed, _} = final.cleanup
  true = final.output_complete?
  ["alpha", "zeta"] = String.split(output.stdout, ["\r\n", "\n"], trim: true)
  {:ok, handle} = Sub.lookup(final.id)
  :ok = Sub.forget(handle)
after
  File.rm!(path)
end
```

Prefer a normal executable and explicit argument vector over a shell. Windows
`cmd.exe` has its own command-tail parsing and is not a general argv-aware
program. Never construct a shell command from untrusted input.

`run` is intended for bounded, one-shot pipe commands, with stdin closed by
default. It services both captured streams. The returned result does not imply
that the child's exit code was zero; check the root outcome, cleanup, and output
completeness. Explicitly forget results when they are no longer needed so that
retained records do not consume capacity indefinitely.

For an interactive process use `Sub.spawn/3`, `Sub.write/3`, `Sub.read/4`, and
`Sub.ack/3`. For execution that must survive a BEAM restart, choose `:recover`
explicitly and read the recovery guide before deploying it. Direct execution
is the default and does not require any recovery directory.
