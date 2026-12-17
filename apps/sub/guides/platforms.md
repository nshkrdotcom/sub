# Platforms

The initial native targets are x86-64 GNU/Linux and x86-64 Windows MSVC. A
native helper is built and installed for the running BEAM's platform; a Windows
BEAM does not use a Linux binary from WSL. NIF and macOS are not implemented.
Probe capabilities rather than selecting a platform feature based only on OS name.

Direct execution does not implicitly invoke a shell. Arguments, working directory,
and environment are passed to the native process launcher. On Windows normal
argv-aware executables use standard quoting of spaces, quotes and backslashes;
shells and applications with custom command-line parsers can behave differently.
`.bat`, `.cmd`, and `.ps1` files require an explicit interpreter policy.
For example, use an explicitly chosen executable and `launcher: {:interpreter,
absolute_path, template}` with `:executable` and `:args` placeholders when the
program is an interpreted script. Do not concatenate untrusted shell commands.

Windows exposes unsigned process exit codes rather than inventing POSIX signals.
Use the supported control capabilities and inspect cancellation-stage outcomes.
Headless Windows graceful interruption is not guaranteed. Inherited Windows
pseudo-environment keys for drive directories are not ordinary environment
variables; set `cwd` explicitly instead. The default credential mode is the
current identity on both platforms. Alternate credentials need operator
configuration, OS privileges and separate environment qualification.

Pipe mode provides binary stdin, independent stdout and stderr, and stdin EOF.
Terminal mode uses a Linux PTY or Windows ConPTY with a single `:terminal` channel:

```elixir
{:ok, handle} = Sub.spawn(executable, args,
  io: {:terminal, %{rows: 24, columns: 80, echo: false}}
)
{:ok, _} = Sub.write(handle, "hello\n")
:ok = Sub.resize(handle, 30, 100)
```

Terminal line discipline, control bytes and newline behavior depend on the child
and OS. Read and ACK the terminal channel rather than stdout or stderr. Resize
can be observed asynchronously by the child. Finish terminal input using its
application protocol or lifecycle controls; stdin half-close is unavailable.
