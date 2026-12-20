defmodule SubPortConsumer do
  @moduledoc "Standalone consumer of Sub's public direct port API."
  alias SubPortConsumer.Witness

  def smoke! do
    {:ok, _} = Application.ensure_all_started(:sub_port_consumer)
    {:ok, caps} = Sub.capabilities()
    :port = caps.transport
    false = caps.recoverable
    true = caps.pipe_binary
    true = caps.independent_stderr
    true = caps.stdin_half_close
    true = caps.vm_death_watch
    :none = caps.terminal
    {sort, newline, containment} = sort_command()
    true = containment in caps.containment_available
    scope = if :group in caps.containment_available, do: :group, else: containment
    false = Code.ensure_loaded?(SubNif)

    {:error, %{code: :invalid_spec}} = Sub.spawn(sort, [], lifetime: :independent)
    other = if containment == :root, do: :strong, else: :root
    {:error, %{code: :invalid_spec}} = Sub.spawn(sort, [], containment: other)

    input = "zeta" <> newline <> "alpha" <> newline
    path = Path.join(System.tmp_dir!(), "sub consumer #{unique_name()}.txt")
    File.write!(path, input, [:exclusive])

    try do
      {:ok, handle} = Sub.spawn(sort, [path], containment: scope)
      :ok = finish!(handle, scope)
    after
      File.rm!(path)
    end

    {:ok, handle} = Sub.spawn(sort, [])
    {:ok, %{phase: :running, pid: pid, attachment_epoch: epoch}} = Sub.status(handle)
    true = is_integer(pid) and pid > 0
    :ok = Sub.detach(handle)
    {:ok, %{pid: ^pid, attachment_epoch: ^epoch}} = Sub.attach(handle)
    {:ok, receipt} = Sub.write(handle, input)
    {:ok, written} = Sub.await_write(handle, receipt.op_id, 15_000)
    :written = written.state
    true = written.written_bytes == byte_size(input)
    {:ok, _} = Sub.close_stdin(handle)
    :ok = finish!(handle, containment)
    :ok
  end

  defp sort_command do
    case :os.type() do
      {:win32, _} ->
        {Path.join(System.fetch_env!("SystemRoot"), "System32/sort.exe"), "\r\n", :strong}

      {:unix, :linux} ->
        {"/usr/bin/sort", "\n", :root}
    end
  end

  defp finish!(handle, containment) do
    {:ok, ^handle} = Sub.lookup(handle.id)
    {:ok, final} = Sub.wait(handle, timeout: 15_000)
    true = final.output_complete?
    true = final.root_exit in [{:code, 0}, {:windows_code, 0}]
    ^containment = final.containment_actual
    {:confirmed, ^containment} = final.cleanup
    {:ok, ^final} = Sub.wait(handle, timeout: 15_000)
    deadline = System.monotonic_time(:millisecond) + 15_000
    {stdout, cursor} = collect(handle, :stdout, 0, <<>>, deadline)
    {<<>>, 0} = collect(handle, :stderr, 0, <<>>, deadline)
    ["alpha", "zeta"] = String.split(stdout, ["\r\n", "\n"], trim: true)
    :ok = Sub.ack(handle, :stdout, cursor)
    :ok = Sub.forget(handle)
    forgotten!(handle.id, System.monotonic_time(:millisecond) + 5_000)
  end

  defp forgotten!(id, deadline) do
    case Sub.lookup(id) do
      {:error, %{code: :not_found}} ->
        :ok

      {:ok, _} ->
        if System.monotonic_time(:millisecond) >= deadline, do: raise("session not reclaimed")
        Process.sleep(10)
        forgotten!(id, deadline)
    end
  end

  defp unique_name, do: Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)

  @doc "Exercise the public API using the assembled release's own native helper."
  def release_smoke do
    artifact = installed!()
    :ok = smoke!()
    # A durable success receipt avoids the Windows stdout/exit ordering race.
    if receipt = System.get_env("SUB_CONSUMER_SMOKE_RECEIPT") do
      File.write!(receipt, JSON.encode!(artifact), [:exclusive])
    end

    IO.puts("SUB_CONSUMER_RELEASE_PASS")
    :ok
  end

  @doc "Hold a default direct workload for an external VM-death witness."
  def release_hold do
    %{path: helper} = installed!()
    {:ok, _} = Application.ensure_all_started(:sub_port_consumer)
    {_sort, _newline, containment} = sort_command()
    fixture = System.fetch_env!("SUB_CONSUMER_HOLD_FIXTURE")
    marker = System.fetch_env!("SUB_CONSUMER_HOLD_MARKER")
    token = unique_name()
    true = Path.type(fixture) == :absolute and Path.type(marker) == :absolute
    false = File.exists?(marker)

    # A sleeping native fixture cannot accidentally pass because the launcher's
    # stdin closed. It is external to the release and has its own finite deadline.
    {:ok, handle} =
      Sub.spawn(fixture, ["release-hold", marker],
        env: %{"SUB_STARTUP_TOKEN" => token},
        deadline_ms: 60_000
      )

    {:ok,
     %{phase: :running, freshness: :authoritative, pid: pid, containment_actual: ^containment}} =
      Sub.status(handle)

    true = is_integer(pid) and pid > 0
    await_marker!(marker, "#{pid} #{token}\n", System.monotonic_time(:millisecond) + 5_000)
    vm = System.pid()
    vm_identity = Witness.identity!(helper, vm)
    root_identity = Witness.identity!(helper, pid)

    {:ok, %{phase: :running, freshness: :authoritative, pid: ^pid, stdin_closed?: false}} =
      Sub.status(handle)

    IO.puts(
      "SUB_CONSUMER_LIVE " <>
        JSON.encode!(%{vm: vm, root: pid, vm_identity: vm_identity, root_identity: root_identity})
    )

    receive do
    after
      45_000 -> raise("external VM-death witness did not arrive")
    end
  end

  defp await_marker!(path, expected, deadline) do
    if System.monotonic_time(:millisecond) >= deadline, do: raise("held workload was not ready")

    case File.read(path) do
      {:ok, ^expected} ->
        :ok

      _ ->
        Process.sleep(10)
        await_marker!(path, expected, deadline)
    end
  end

  defp installed! do
    false = Code.ensure_loaded?(Mix)
    # The code server may use Windows short names for some components. The
    # external qualification runner proves the root and priv by OS object
    # identity; this process reports the paths it actually uses.
    root = :code.root_dir() |> List.to_string() |> Path.expand()
    priv = :code.priv_dir(:sub) |> List.to_string() |> Path.expand()
    %File.Stat{type: :directory} = File.lstat!(priv)
    true = Enum.sort(File.ls!(priv)) == ["installed-native.json", "native"]
    manifest = File.read!(Path.join(priv, "installed-native.json")) |> JSON.decode!()
    name = manifest["name"]
    true = is_binary(name) and name == Path.basename(name)
    1 = manifest["schema"]
    true = File.ls!(Path.join(priv, "native")) == [name]
    path = Path.join([priv, "native", name])
    %File.Stat{type: :regular, size: size} = File.lstat!(path)
    ^size = manifest["size"]
    hash = Base.encode16(:crypto.hash(:sha256, File.read!(path)), case: :lower)
    ^hash = manifest["sha256"]
    1 = manifest["protocol_major"]
    "1.20.5" = System.version()
    "29" = :erlang.system_info(:otp_release) |> List.to_string()

    {:ok, {Sub.Transport, [imports: imports]}} =
      :beam_lib.chunks(:code.which(Sub.Transport), [:imports])

    false = {:persistent_term, :get, 2} in imports

    artifact = %{
      path: path,
      priv: priv,
      release_root: root,
      sha256: hash,
      target: manifest["target"],
      vm: System.pid(),
      visible_build_tools:
        Map.new(~w(mix elixir cargo rustc rustup), &{&1, System.find_executable(&1)})
    }

    IO.puts("SUB_CONSUMER_ARTIFACT " <> JSON.encode!(artifact))
    artifact
  end

  defp collect(handle, channel, cursor, acc, deadline) do
    remaining = deadline - System.monotonic_time(:millisecond)
    if remaining <= 0, do: raise("consumer output deadline")
    {:ok, result} = Sub.read(handle, channel, cursor, timeout: remaining)
    nil = result.gap
    data = acc <> result.data
    if byte_size(data) > 1024, do: raise("unexpected consumer output size")

    if result.eof?,
      do: {data, result.next_cursor},
      else: collect(handle, channel, result.next_cursor, data, deadline)
  end
end
