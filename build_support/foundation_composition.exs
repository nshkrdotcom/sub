# Fixed native composition assertions. Invoked only by SubBuild.Foundation after
# actual build/sign/target/source checks; decoded input never supplies callbacks.
Code.require_file("foundation_source.exs", __DIR__)
Code.require_file("command_child.exs", __DIR__)
SubBuild.CommandChild.admit!()

defmodule SubBuild.Foundation.Composition do
  alias SubBuild.Foundation.Source
  alias SubCore.Wire.Frame
  @namespace String.duplicate("01", 16)
  @session String.duplicate("02", 16)
  @incarnation String.duplicate("03", 16)
  @operation String.duplicate("04", 16)
  @context :binary.copy(<<1>>, 48)

  def run!(input, output) do
    Process.flag(:trap_exit, true)
    value = Source.json!(input)
    Source.exact!(value, ~w(schema target source_identity seed artifacts work))
    true = value["schema"] == "sub.foundation.composition-input/1"
    Source.exact!(value["artifacts"], ~w(full lean independent fixture))
    Enum.each(value["artifacts"], fn {_, pin} -> Source.verify_pin!(pin) end)
    true = Path.type(value["work"]) == :absolute
    false = File.exists?(value["work"])
    File.mkdir!(value["work"])
    Process.put(:composition_ports, %{})
    Process.put(:composition_records, [])
    Process.put(:composition_end, now() + 45_000)
    fixture = value["artifacts"]["fixture"]["path"]
    # The actual selected native root and independent OS watcher are positive
    # controls for the same fixture whose noncreation is asserted below.
    positive = positive!(value["artifacts"]["full"]["path"], fixture, value["work"])
    lean = refused!(value["artifacts"]["lean"]["path"], fixture, value["work"])
    true = map_size(Process.get(:composition_ports)) == 0
    Enum.each(value["artifacts"], fn {_, pin} -> Source.verify_pin!(pin) end)
    result = %{"schema" => "sub.foundation.composition-native/1", "owner_pid" => String.to_integer(System.pid()), "target" => value["target"],
      "source_identity" => value["source_identity"], "seed" => value["seed"],
      "positive" => positive, "lean" => lean,
      "originals" => Enum.reverse(Process.get(:composition_records)), "cleanup" => "complete",
      "barriers" => ["original_root_watch_ready_before_vm_release", "original_root_exit_before_watcher_receipt",
        "each_original_helper_EOF_and_exit_before_driver_close", "each_original_driver_DOWN_before_next_case"]}
    File.write!(output, JSON.encode!(result) <> "\n", [:exclusive, :sync])
  catch
    kind, reason ->
      # Failure never proceeds to another assertion. The record names original
      # native PIDs/Ports still awaiting physical receipts; a caller timeout or
      # failure return is not a successful cleanup observation.
      unresolved = Process.get(:composition_ports, %{})
      failure = %{"schema" => "sub.foundation.composition-failure/1", "owner_pid" => String.to_integer(System.pid()), "state" => "executed_failed",
        "reason" => inspect({kind, reason}, printable_limit: 4096), "cleanup" => "unconfirmed",
        "originals" => Enum.map(unresolved, fn {port, row} ->
          row |> Map.delete(:monitor) |> Map.put(:port, inspect(port)) |> Map.new(fn {k, v} -> {to_string(k), v} end)
        end)}
      try do
        unless File.exists?(output), do: File.write!(output, JSON.encode!(failure) <> "\n", [:exclusive, :sync])
      catch
        _, _ -> :ok
      end
      # Release only the fixture's original authority gate, then observe the
      # original native owners. Do not close a live helper Port to fake exit.
      Enum.each(unresolved, fn {port, row} ->
        if row.role in ["vm", "native-command", "root-watcher"] do
          # Watch's receipt byte is consumed only after its original OS wait.
          # Queueing it cannot release the original process observation.
          try do Port.command(port, <<1>>, [:nosuspend]) catch _, _ -> :ok end
        end
      end)
      retire_failed_originals!()
      File.write!(output <> ".retirement.json", JSON.encode!(%{
        "schema" => "sub.foundation.failed-original-retirement/1", "owner_pid" => String.to_integer(System.pid()),
        "qualification_pass" => false, "logical_result_unchanged" => true,
        "originals" => Enum.reverse(Process.get(:composition_records)),
        "native_scope_cleanup" => "not_inferred_from_helper_exit"}) <> "\n", [:exclusive, :sync])
      :erlang.raise(kind, reason, __STACKTRACE__)
  end

  defp positive!(helper, fixture, work) do
    {vm, port, vm_identity, capabilities} = attach!(helper, fixture)
    true = capabilities["native_variant"] == "full" and capabilities["pipe_binary"]
    marker = Path.join(work, "positive-root")
    selected = spec(fixture, work, marker)
    send_frame!(port, :start, 2, 1, start(selected))
    %{"phase" => "running", "pid" => pid} = ok!(port, 2)
    marker_wait = open!(fixture, ["wait-marker", marker, Integer.to_string(byte_size("#{pid} test=value\n")), "7000"], "marker-watcher")
    retire!(marker_wait)
    true = File.read!(marker) == "#{pid} test=value\n"
    original = line!(helper, ["vm-identity", Integer.to_string(pid)])
    watcher = open!(fixture, ["watch", Integer.to_string(pid)], "root-watcher")
    "ready" = line_data!(watcher)
    ^original = line!(helper, ["vm-identity", Integer.to_string(pid)])
    # Ready is an original handle/pidfd admission barrier, never a PID lookup
    # after disposal. VM release must cause custody to kill and wait this root.
    command!(vm, <<1>>)
    "exited" = line_data!(watcher)
    command!(watcher, <<1>>)
    retire!(watcher)
    retire!(vm)
    retire!(port)
    true = File.read!(marker) == "#{pid} test=value\n"
    %{"root_pid" => pid, "root_identity" => original, "vm_identity" => vm_identity,
      "marker" => Source.pin!(marker), "capabilities" => capabilities,
      "watch_ready_before_authority_loss" => true, "original_root_exit" => true}
  end

  defp refused!(helper, fixture, work) do
    {vm, port, vm_identity, capabilities} = attach!(helper, fixture)
    true = capabilities["native_variant"] == "lean" and capabilities["pipe_binary"] == false
    marker = Path.join(work, "refused-root")
    selected = spec(fixture, work, marker) |> Map.put(:stdin, "pipe")
    send_frame!(port, :start, 2, 1, start(selected))
    first = error!(port, 2, "unsupported_capability")
    send_frame!(port, :start, 3, 1, start(selected))
    ^first = error!(port, 3, "unsupported_capability")
    # A different operation with a custody-only spec cannot turn the cached
    # refusal into an implicit variant switch or a second acquisition.
    send_frame!(port, :start, 4, 1, start(spec(fixture, work, marker), String.duplicate("05", 16)))
    error!(port, 4, "session_exists")
    send_frame!(port, :snapshot, 5, 1, %{})
    %{kind: :snapshot_reply, payload: snapshot} = frame!(port, :snapshot_reply, 5)
    %{"pid" => nil, "startup_operation" => @operation,
      "startup_failure" => "unsupported_capability", "interaction" => %{"resources" => resources}} = snapshot
    true = Enum.all?(resources, fn {_, count} -> count == 0 end)
    false = File.exists?(marker)
    command!(vm, <<1>>)
    retire!(vm)
    retire!(port)
    false = File.exists?(marker)
    %{"vm_identity" => vm_identity, "capabilities" => capabilities, "refusal" => first,
      "snapshot" => snapshot, "same_operation_cached" => true,
      "different_operation_refused" => true, "marker_absent_after_original_exit" => true}
  end

  defp attach!(helper, fixture) do
    vm = open!(fixture, ["vm"], "vm")
    "ready" = line_data!(vm)
    owner = Integer.to_string(Process.get(:composition_ports)[vm].os_pid)
    identity = line!(helper, ["vm-identity", owner])
    port = open!(helper, ["direct", @namespace, @session, @incarnation, owner, identity], "guardian", packet: 4)
    send_frame!(port, :hello, 1, 0, %{namespace_id: @namespace, session_id: @session,
      incarnation: @incarnation, vm_identity: hash(owner), minor: 0})
    %{kind: :attached, epoch: 1, payload: %{"capabilities" => capabilities,
      "state_summary" => %{"phase" => "prepared", "pid" => nil}}} = frame!(port, :attached, 1)
    {vm, port, identity, capabilities}
  end

  defp spec(fixture, work, marker) do
    env = [["SUB_STARTUP_TOKEN", "test=value"]]
    env = if value = System.get_env("SystemRoot"), do: [["SystemRoot", value] | env], else: env
    %{executable: fixture, args: ["hold", marker], cwd: work, env: env,
      containment: if(match?({:win32, _}, :os.type()), do: "strong", else: "root"),
      stdin: "closed", stdout: "discard", stderr: "discard", bootstrap: nil,
      deadline_ms: nil, idle_timeout_ms: nil, drain_timeout_ms: 100,
      required_capabilities: [["vm_death_watch", true]], overflow: "block",
      output_bytes: 0, retention_ms: 60_000, cancel_plan: [["kill", 0]]}
  end
  defp start(spec, op \\ @operation), do: %{op_id: op, spec_digest: hash(JSON.encode!(spec)), spec: spec}
  defp hash(bytes), do: Base.encode16(:crypto.hash(:sha256, bytes), case: :lower)
  defp now, do: System.monotonic_time(:millisecond)
  defp left!, do: max(0, Process.get(:composition_end) - now())

  defp open!(path, args, role, extra \\ []) do
    true = map_size(Process.get(:composition_ports)) < 6
    platform = if match?({:win32, _}, :os.type()), do: [:overlapped_io], else: []
    port = Port.open({:spawn_executable, String.to_charlist(path)}, platform ++ extra ++
      [:binary, :use_stdio, :hide, :eof, :exit_status, args: Enum.map(args, &String.to_charlist/1)])
    monitor = :erlang.monitor(:port, port)
    {:os_pid, pid} = Port.info(port, :os_pid)
    row = %{role: role, path: path, os_pid: pid, monitor: monitor, eof: false,
      exit_status: nil, down: false, bytes: 0}
    Process.put(:composition_ports, Map.put(Process.get(:composition_ports), port, row))
    port
  end
  defp command!(port, bytes), do: true = Port.command(port, bytes, [:nosuspend])
  defp send_frame!(port, kind, request, epoch, payload) do
    subject = %{role: :control, generation: 0, namespace: Base.decode16!(@namespace, case: :lower),
      id: Base.decode16!(@session, case: :lower), incarnation: Base.decode16!(@incarnation, case: :lower)}
    {:ok, bytes} = Frame.encode(kind, request, epoch, payload, @context, subject)
    command!(port, bytes)
  end
  defp frame!(port, kind, request) do
    {:data, bytes} = event!(port)
    {:ok, value} = Frame.decode(bytes)
    if value.kind == :event do
      frame!(port, kind, request)
    else
      ^kind = value.kind
      ^request = value.request
      value
    end
  end
  defp ok!(port, request) do
    %{payload: %{"status" => "ok", "result" => result}} = frame!(port, :reply, request)
    result
  end
  defp error!(port, request, code) do
    %{payload: %{"status" => "error", "error" => %{"code" => ^code} = result}} = frame!(port, :reply, request)
    result
  end
  defp line!(path, args) do
    port = open!(path, args ++ ["--await-receipt"], "native-command")
    result = line_data!(port)
    command!(port, <<1>>)
    retire!(port)
    result
  end
  defp line_data!(port, acc \\ <<>>) do
    {:data, bytes} = event!(port)
    acc = acc <> bytes
    true = byte_size(acc) <= 4096
    if String.ends_with?(acc, "\n") do
      [line] = String.split(acc, "\n", trim: true)
      line
    else
      line_data!(port, acc)
    end
  end
  defp event!(port) do
    row = Process.get(:composition_ports)[port]
    monitor = row.monitor
    receive do
      {^port, {:data, bytes}} = message ->
        count = row.bytes + byte_size(bytes)
        true = count <= 1_048_576
        update!(port, %{row | bytes: count})
        elem(message, 1)
      {^port, :eof} -> update!(port, %{row | eof: true}); :eof
      {^port, {:exit_status, code}} -> update!(port, %{row | exit_status: code}); {:exit_status, code}
      {:DOWN, ^monitor, :port, ^port, _} -> update!(port, %{row | down: true}); :down
      {:EXIT, ^port, _} -> event!(port)
    after
      left!() -> raise "original native obligation did not complete: #{inspect(row)}"
    end
  end
  defp update!(port, row), do: Process.put(:composition_ports, Map.put(Process.get(:composition_ports), port, row))
  defp retire!(port) do
    row = Process.get(:composition_ports)[port]
    cond do
      row.eof and is_integer(row.exit_status) ->
        true = row.exit_status == 0
        unless row.down do
          if Port.info(port), do: Port.close(port)
          await_down!(port)
        end
        record = Process.get(:composition_ports)[port] |> Map.delete(:monitor)
        Process.put(:composition_records, [Map.new(record, fn {k, v} -> {to_string(k), v} end) | Process.get(:composition_records)])
        Process.put(:composition_ports, Map.delete(Process.get(:composition_ports), port))
        :ok
      true ->
        case event!(port) do
          {:data, bytes} ->
            {:ok, %{kind: :event}} = Frame.decode(bytes)
          _ -> :ok
        end
        retire!(port)
    end
  end
  defp await_down!(port) do
    if Process.get(:composition_ports)[port].down, do: :ok,
      else: (event!(port); await_down!(port))
  end

  defp retire_failed_originals! do
    # The logical deadline and failure record are immutable. Physical
    # retirement has no replacement deadline: retain every original Port and
    # discard bounded observations until original EOF, exit and driver DOWN.
    # A missing receipt holds this one VM/outer command lane indefinitely.
    Enum.each(Process.get(:composition_ports), fn {port, row} ->
      if row.eof and is_integer(row.exit_status) do
        if row.down do
          record = row |> Map.delete(:monitor) |> Map.new(fn {k, v} -> {to_string(k), v} end)
          Process.put(:composition_records, [record | Process.get(:composition_records)])
          Process.put(:composition_ports, Map.delete(Process.get(:composition_ports), port))
        else
          if Port.info(port) do
            try do Port.close(port) catch _, _ -> :ok end
          end
        end
      end
    end)
    ports = Process.get(:composition_ports)
    unless map_size(ports) == 0 do
      receive do
        {port, {:data, bytes}} when is_map_key(ports, port) ->
          row = ports[port]
          update!(port, %{row | bytes: min(18_446_744_073_709_551_615, row.bytes + byte_size(bytes))})
        {port, :eof} when is_map_key(ports, port) -> update!(port, %{ports[port] | eof: true})
        {port, {:exit_status, code}} when is_map_key(ports, port) and is_integer(code) ->
          update!(port, %{ports[port] | exit_status: code})
        {:DOWN, monitor, :port, port, _} when is_map_key(ports, port) ->
          if ports[port].monitor == monitor, do: update!(port, %{ports[port] | down: true})
        {:EXIT, port, _} when is_map_key(ports, port) -> :ok
      end
      retire_failed_originals!()
    end
  end
end

[input, output] = System.argv()
SubBuild.Foundation.Composition.run!(input, output)
