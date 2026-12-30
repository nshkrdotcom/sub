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
    {:error, %{code: :not_found}} = Sub.lookup(handle.id)
    :ok
  end

  defp unique_name, do: Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false)

  @doc "Exercise the public API using the assembled release's own native helper."
  def release_smoke do
    artifact = installed!()
    before = Application.started_applications() |> Enum.map(&elem(&1, 0))
    :ok = smoke!()
    started = Application.started_applications() |> Enum.map(&elem(&1, 0))
    apps = Application.spec(:sub, :applications)
    false = Code.ensure_loaded?(SubInd)
    false = Code.ensure_loaded?(SubAgent)
    false = Code.ensure_loaded?(SubIndRemote.Agent)

    false =
      Enum.any?(
        [:ssl, :public_key, :inets, :sub_ind_remote],
        &(&1 in started or &1 in apps)
      )

    IO.puts([
      "Direct dependencies and started applications: ",
      inspect({apps, started -- before})
    ])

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
    fallback = System.monotonic_time(:millisecond) + 45_000
    {:ok, _} = Application.ensure_all_started(:sub_port_consumer)
    {_sort, _newline, containment} = sort_command()
    fixture = System.fetch_env!("SUB_CONSUMER_HOLD_FIXTURE")
    marker = System.fetch_env!("SUB_CONSUMER_HOLD_MARKER")
    token = unique_name()
    true = Path.type(fixture) == :absolute and Path.type(marker) == :absolute
    false = File.exists?(marker)
    false = File.exists?(marker <> ".pinned")

    # The external workload ignores stdin, including EOF, and has a finite lifetime.
    {:ok, handle} =
      Sub.spawn(fixture, ["release-hold", marker],
        env: %{"SUB_STARTUP_TOKEN" => token},
        deadline_ms: 60_000
      )

    {:ok,
     %{phase: :running, freshness: :authoritative, pid: pid, containment_actual: ^containment}} =
      Sub.status(handle)

    true = is_integer(pid) and pid > 0
    vm = System.pid()
    vm_identity = Witness.identity!(helper, vm)
    root_identity = Witness.identity!(helper, pid)

    IO.puts(
      "SUB_CONSUMER_PIN " <>
        JSON.encode!(%{vm: vm, root: pid, vm_identity: vm_identity, root_identity: root_identity})
    )

    # The external runner opens the gate only after both witnesses are armed.
    expected = "#{pid} #{token}\n"

    watcher =
      Witness.open(fixture, ["wait-marker", marker, to_string(byte_size(expected)), "35000"], 64)

    try do
      Witness.exit!(watcher, 35_000)
      ^expected = File.read!(marker)
    after
      Witness.close(watcher)
    end

    {:ok, %{phase: :running, freshness: :authoritative, pid: ^pid, stdin_closed?: false}} =
      Sub.status(handle)

    IO.puts("SUB_CONSUMER_LIVE")

    receive do
    after
      max(0, fallback - System.monotonic_time(:millisecond)) ->
        raise("external VM-death witness did not arrive")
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
    2 = manifest["protocol_major"]
    true = Version.match?(System.version(), ">= 1.18.0")
    true = String.to_integer(System.otp_release()) >= 28

    {:ok, {Sub.Runtime.Session, [imports: imports]}} =
      :beam_lib.chunks(:code.which(Sub.Runtime.Session), [:imports])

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
