lane_path = Path.join(__DIR__, "command_lane.ex")
{:defmodule, _, [_, [do: lane_body]]} = Code.string_to_quoted!(File.read!(lane_path))
child_path = Path.join(__DIR__, "command_child_owner.exs")
{child_body, _} = Code.eval_file(child_path)
scope_paths = Enum.map(~w(native_scope_files.ex native_scope_image.ex native_scope_ownership.ex native_scope.ex),
  &Path.join(__DIR__, &1))
[files_body, image_body, ownership_body, scope_body] = Enum.map(scope_paths, fn path ->
  {:defmodule, _, [_, [do: body]]} = Code.string_to_quoted!(File.read!(path))
  body
end)
scope_helper = Path.join(__DIR__, "native_scope.py")

quote do
  @external_resource unquote(lane_path)
  defmodule Lane do
    unquote(lane_body)
  end
  @moduledoc false
  alias __MODULE__.Lane, as: CommandLane
  @external_resource unquote(child_path)
  unquote(child_body)
  for path <- unquote(scope_paths), do: @external_resource path
  defmodule NativeScope do
    @helper unquote(scope_helper)
    @external_resource @helper
    defmodule Files do
      unquote(files_body)
    end
    defmodule PythonImage do
      unquote(image_body)
    end
    defmodule Ownership do
      unquote(ownership_body)
    end
    unquote(scope_body)
  end
  alias __MODULE__.NativeScope, as: OriginalNativeScope

  def scope!(executable, args, opts \\ []),
    do: OriginalNativeScope.run!(__MODULE__, executable, args, opts)

  # One finite command owner per build step. The caller's original end also
  # covers Port.open; a late OS acquisition is cleanup-only. Closing a Port is
  # recorded as an I/O disposition, never as child or descendant cessation.
  def run(executable, args, opts \\ []) do
    started = System.monotonic_time(:millisecond)
    if Process.get({__MODULE__, :unresolved}),
      do: raise("command owner retains unresolved native work; no new build command is admitted")
    timeout = Keyword.get(opts, :timeout, 1_800_000)
    limit = Keyword.get(opts, :max_output, 8_388_608)
    unless is_integer(timeout) and timeout in 1..7_200_000 and
             is_integer(limit) and limit in 1..8_388_608,
      do: raise(ArgumentError, "invalid finite command limits")
    executable = System.find_executable(executable) || raise(ArgumentError, "command executable unavailable")
    cwd = Path.expand(Keyword.fetch!(opts, :cd))
    audit = Path.expand(Keyword.fetch!(opts, :audit))
    unless is_list(args) and length(args) <= 256 and
             Enum.all?(args, &(is_binary(&1) and byte_size(&1) <= 32_768 and not String.contains?(&1, <<0>>))) and
             Enum.sum(Enum.map(args, &byte_size/1)) <= 1_048_576,
      do: raise(ArgumentError, "invalid bounded command arguments")
    env = Keyword.get(opts, :env, [])
    unless is_list(env) and length(env) <= 256 and Enum.all?(env, fn
             {key, value} when is_binary(key) and (is_binary(value) or is_nil(value)) ->
               byte_size(key) in 1..256 and not String.contains?(key, [<<0>>, "="]) and
                 (is_nil(value) or (byte_size(value) <= 32_768 and not String.contains?(value, <<0>>)))
             _ -> false
           end), do: raise(ArgumentError, "invalid child environment")
    {registered_child,env} = child_prepare(Keyword.get(opts,:registered_child),env)
    File.mkdir_p!(audit)
    id = Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)
    deadline = min(started + timeout, Keyword.get(opts, :deadline, started + timeout))
    :ok = CommandLane.ensure_admission!(deadline)
    base = %{schema: "sub.build-command/2", command_id: id, executable: executable,
      executable_sha256: executable_digest!(executable), argv: args, cwd: cwd,
      creator_pid: System.pid(), environment: Map.new(env, fn {key, value} -> {key, if(is_nil(value), do: nil, else: digest(value))} end),
      original_deadline_ms: deadline, started_ms: started, output_limit: limit,
      root_exit_observed: false, descendant_cessation: "not_asserted"}
    write!(audit, id <> ".intent.json", Map.put(base, :state, "acquisition_pending"))
    lease = CommandLane.reserve!(:command, %{command_id: id, audit: audit, executable: executable,
      maximum_owned_processes: if(is_nil(registered_child),do: 1,else: 3)}, deadline)
    parent = self()
    ref = make_ref()
    {owner, monitor} = spawn_monitor(fn ->
      Process.flag(:trap_exit, true)
      :ok = CommandLane.register!(lease)
      Process.put({__MODULE__, :lease}, lease)
      Process.put({__MODULE__, :registered_child},
        if(is_nil(registered_child),do: nil,else: %{registered_child|ending: deadline}))
      Process.put({__MODULE__, :child_audit}, {audit,id})
      caller = Process.monitor(parent)
      result = acquire(executable, args, cwd, env, deadline, limit, parent, ref,
        caller, Keyword.get(opts, :observer), base, audit)
      result = if executable_digest!(executable) == base.executable_sha256,
        do: result, else: Map.put(result, :state, "executable_changed")
      check = Keyword.get(opts, :retirement_check, fn _ -> :ok end)
      true = is_function(check, 1)
      native_retired = result.root_exit_observed and result.output_complete and
        (is_nil(registered_child) or result.registered_child.valid) and check.(result) == :ok
      result = Map.put(result, :native_retirement_verified, native_retired)
      output = result.output
      File.write!(Path.join(audit, id <> ".output"), output, [:binary, :exclusive, :sync])
      record = base |> Map.merge(Map.delete(result, :output))
        |> Map.put(:elapsed_ms, System.monotonic_time(:millisecond) - started)
        |> Map.put(:output_bytes, byte_size(output)) |> Map.put(:output_sha256, digest(output))
        |> Map.put(:output_path, Path.join(audit, id <> ".output"))
      write!(audit, id <> ".final.json", record)
      CommandLane.completed(lease, native_retired, Map.take(record, [:command_id, :os_pid, :root_exit_observed, :output_complete, :exit_status, :native_retirement_verified]))
      Process.demonitor(caller, [:flush])
      send(parent, {ref, :result, Map.put(record, :output, output)})
    end)
    result = await(owner, monitor, ref, deadline, base, audit, nil, nil)
    if result.root_exit_observed and result.output_complete and result.owner_down_observed and
         Map.get(result, :native_retirement_verified, false) do
      :ok = CommandLane.join!(lease, deadline)
    else
      CommandLane.fence(lease, "logical_or_native_completion_unresolved")
    end
    result
  end

  def run!(executable, args, opts \\ []) do
    result = run(executable, args, opts)
    unless result.state == "exited" and result.exit_status == 0 and result.output_complete and
             result.root_exit_observed and result.owner_down_observed and result.native_retirement_verified,
      do: raise("native build command failed (#{result.state}); retain command #{result.command_id} and its original resources")
    result
  end

  defp acquire(executable, args, cwd, env, deadline, limit, parent, ref, caller, observer, base, audit) do
    if System.monotonic_time(:millisecond) >= deadline or not Process.alive?(parent) do
      outcome("expired_or_caller_down_before_acquisition", nil, [], nil, false)
    else
      case open(executable, args, cwd, env) do
        {:ok, port} -> acquired(port, deadline, limit, parent, ref, caller, observer, base, audit)
        :failed -> outcome("acquisition_failed", nil, [], nil, false)
      end
    end
  end

  defp open(executable, args, cwd, env) do
    platform = if match?({:win32, _}, :os.type()), do: [:overlapped_io], else: []
    port = Port.open({:spawn_executable, String.to_charlist(executable)}, platform ++
      [:binary, :exit_status, :eof, :use_stdio, :stderr_to_stdout, :hide,
       args: Enum.map(args, &String.to_charlist/1), cd: String.to_charlist(cwd),
       env: Enum.map(env, fn {k, v} -> {String.to_charlist(k), if(is_nil(v), do: false, else: String.to_charlist(v))} end)])
    {:ok, port}
  rescue
    _ -> :failed
  end

  defp acquired(port, deadline, limit, parent, ref, caller, observer, base, audit) do
    os_pid = case Port.info(port, :os_pid) do {:os_pid, pid} -> pid; _ -> nil end
    CommandLane.acquired(Process.get({__MODULE__, :lease}), os_pid)
    send(parent, {ref, :acquired, os_pid})
    if is_pid(observer), do: send(observer, {:sub_build_command, ref, :acquired, self(), os_pid})
    result = try do
      write!(audit, base.command_id <> ".acquired.json",
        Map.merge(base, %{state: "acquired", os_pid: os_pid, root_exit_observed: false}))
      collect(port, deadline, limit, parent, caller, ref, observer, os_pid, [], 0, nil, false)
    catch
      kind, reason ->
        # Even receipt I/O failure cannot drop the original process wait.
        {chunks, code, eof} = Process.get({__MODULE__, :original_receipt, port}, {[], nil, false})
        failed(port, parent, ref, observer, os_pid, chunks, code, eof,
          "owner_observation_failed:" <> inspect({kind, reason}, limit: 4, printable_limit: 256))
    end
    true = result.root_exit_observed and result.output_complete
    if is_pid(observer), do: send(observer,{:sub_build_command,ref,:root_retired,self(),os_pid})
    close(port)
    Process.delete({__MODULE__, :original_receipt, port})
    child_retire(result,deadline,parent,ref,observer)
  end

  defp collect(_port, deadline, _limit, _parent, _caller, _ref, _observer, pid, chunks, _size, code, true)
       when is_integer(code), do: outcome(
         if(System.monotonic_time(:millisecond) < deadline, do: "exited", else: "deadline"), pid, chunks, code, true)
  defp collect(port, deadline, limit, parent, caller, ref, observer, pid, chunks, size, code, eof) do
    Process.put({__MODULE__, :original_receipt, port}, {chunks, code, eof})
    if System.monotonic_time(:millisecond) >= deadline or child_failed?() do
      failed(port, parent, ref, observer, pid, chunks, code, eof, "deadline")
    else
      receive do
        {^port, {:data, bytes}} ->
          child_note(port,{:outer_data,bytes})
          if size + byte_size(bytes) <= limit do
            if size == 0 and is_pid(observer), do: send(observer, {:sub_build_command, ref, :first_output})
            collect(port, deadline, limit, parent, caller, ref, observer, pid, [bytes | chunks],
              size + byte_size(bytes), code, eof)
          else
            failed(port, parent, ref, observer, pid, chunks, code, eof, "output_limit")
          end
        {^port, :eof} ->
          collect(port, deadline, limit, parent, caller, ref, observer, pid, chunks, size, code, true)
        {^port, {:exit_status, status}} ->
          collect(port, deadline, limit, parent, caller, ref, observer, pid, chunks, size, status, eof)
        {:EXIT, ^port, :normal} ->
          collect(port, deadline, limit, parent, caller, ref, observer, pid, chunks, size, code, eof)
        {:EXIT, ^port, _} -> failed(port, parent, ref, observer, pid, chunks, code, eof, "port_failed")
        {:DOWN, ^caller, :process, _, _} -> failed(port, parent, ref, observer, pid, chunks, code, eof, "caller_down")
        {^ref, :cancel} -> failed(port, parent, ref, observer, pid, chunks, code, eof, "deadline")
        {other, {:data, _}} = event when is_port(other) ->
          child_note(port,event)
          collect(port,deadline,limit,parent,caller,ref,observer,pid,chunks,size,code,eof)
        {other, :eof} = event when is_port(other) ->
          child_note(port,event)
          collect(port,deadline,limit,parent,caller,ref,observer,pid,chunks,size,code,eof)
        {other, {:exit_status, _}} = event when is_port(other) ->
          child_note(port,event)
          collect(port,deadline,limit,parent,caller,ref,observer,pid,chunks,size,code,eof)
        {:EXIT, other, _} = event when is_port(other) ->
          child_note(port,event)
          collect(port,deadline,limit,parent,caller,ref,observer,pid,chunks,size,code,eof)
        {:DOWN, _, :port, _, _} = event ->
          child_note(port,event)
          collect(port,deadline,limit,parent,caller,ref,observer,pid,chunks,size,code,eof)
      after
        max(deadline - System.monotonic_time(:millisecond), 0) -> failed(port, parent, ref, observer, pid, chunks, code, eof, "deadline")
      end
    end
  end

  defp failed(port, parent, ref, observer, pid, chunks, code, eof, state) do
    child_close_admission()
    send(parent, {ref, :logical_failure, state, pid})
    CommandLane.fence(Process.get({__MODULE__, :lease}), state)
    if is_pid(observer), do: send(observer, {:sub_build_command, ref, :retiring, self(), pid})
    retain_original(port, ref, pid, chunks, code, eof, state, 0)
  end

  defp retain_original(_port, _ref, pid, chunks, code, true, state, discarded)
       when is_integer(code), do: Map.put(outcome(state, pid, chunks, code, true), :discarded_bytes, discarded)
  defp retain_original(port, ref, pid, chunks, code, eof, state, discarded) do
    Process.put({__MODULE__, :original_receipt, port}, {chunks, code, eof})
    # Logical failure is not a process wait. Discard further bytes while the
    # original linked Port retains the wait identity. No replacement branch.
    receive do
      {^port, {:data, bytes}} ->
        child_note(port,{:outer_data,bytes})
        retain_original(port, ref, pid, chunks, code, eof, state,
          min(18_446_744_073_709_551_615, discarded + byte_size(bytes)))
      {^port, :eof} -> retain_original(port, ref, pid, chunks, code, true, state, discarded)
      {^port, {:exit_status, status}} when is_integer(status) ->
        retain_original(port, ref, pid, chunks, status, eof, state, discarded)
      {:EXIT, ^port, _} -> retain_original(port, ref, pid, chunks, code, eof, state, discarded)
      {^ref, :cancel} -> retain_original(port, ref, pid, chunks, code, eof, state, discarded)
      {:DOWN, _, :process, _, _} -> retain_original(port, ref, pid, chunks, code, eof, state, discarded)
      {other, {:data, _}} = event when is_port(other) ->
        child_note(port,event)
        retain_original(port,ref,pid,chunks,code,eof,state,discarded)
      {other, :eof} = event when is_port(other) ->
        child_note(port,event)
        retain_original(port,ref,pid,chunks,code,eof,state,discarded)
      {other, {:exit_status, _}} = event when is_port(other) ->
        child_note(port,event)
        retain_original(port,ref,pid,chunks,code,eof,state,discarded)
      {:EXIT, other, _} = event when is_port(other) ->
        child_note(port,event)
        retain_original(port,ref,pid,chunks,code,eof,state,discarded)
      {:DOWN, _, :port, _, _} = event ->
        child_note(port,event)
        retain_original(port,ref,pid,chunks,code,eof,state,discarded)
    end
  end

  defp outcome(state, pid, chunks, code, eof), do:
    %{state: state, os_pid: pid, output: chunks |> Enum.reverse() |> IO.iodata_to_binary(),
      exit_status: code, root_exit_observed: is_integer(code), output_complete: eof,
      cleanup: if(is_integer(code), do: "root_exit_observed", else: "unresolved_process; preserve original command identity")}

  defp await(owner, monitor, ref, deadline, base, audit, pid, result) do
    if System.monotonic_time(:millisecond) >= deadline do
      send(owner, {ref, :cancel})
      logical(base, audit, pid, "deadline", false)
    else
      await_observation(owner, monitor, ref, deadline, base, audit, pid, result)
    end
  end

  defp await_observation(owner, monitor, ref, deadline, base, audit, pid, result) do
    receive do
      {^ref, :acquired, observed} -> await(owner, monitor, ref, deadline, base, audit, observed, result)
      {^ref, :logical_failure, state, observed} -> logical(base, audit, observed, state, false)
      {^ref, :result, completed} -> await(owner, monitor, ref, deadline, base, audit, pid, completed)
      {:DOWN, ^monitor, :process, ^owner, :normal} when is_map(result) ->
        unless result.root_exit_observed, do: Process.put({__MODULE__, :unresolved}, base.command_id)
        retired = Map.put(result, :owner_down_observed, true)
        write!(audit, base.command_id <> ".owner-down.json", Map.delete(retired, :output))
        if System.monotonic_time(:millisecond) < deadline,
          do: retired, else: logical(base, audit, pid, "deadline", true)
      {:DOWN, ^monitor, :process, ^owner, _} ->
        logical(base, audit, pid, "owner_failed", true)
    after
      max(deadline - System.monotonic_time(:millisecond), 0) ->
        send(owner, {ref, :cancel})
        # Keep the original owner/monitor. Its later final receipt is separate;
        # it cannot change this returned logical deadline into a successful run.
        logical(base, audit, pid, "deadline", false)
    end
  end

  defp logical(base, audit, pid, state, down) do
    Process.put({__MODULE__, :unresolved}, base.command_id)
    record = base |> Map.merge(outcome(state, pid, [], nil, false))
      |> Map.put(:owner_down_observed, down)
    write!(audit, base.command_id <> ".logical.json", Map.delete(record, :output))
    record
  end

  defp close(port) do
    Port.close(port)
  rescue
    ArgumentError -> :ok
  end
  defp write!(root, name, record), do: File.write!(Path.join(root, name), JSON.encode!(record), [:exclusive, :sync])
  defp executable_digest!(path) do
    %File.Stat{type: :regular, size: size} = File.stat!(path)
    unless size in 1..134_217_728, do: raise(ArgumentError, "executable size exceeds build bound")
    File.open!(path, [:read, :binary], fn io ->
      body = IO.binread(io, 134_217_729)
      unless is_binary(body) and byte_size(body) == size,
        do: raise(ArgumentError, "executable changed during inspection")
      digest(body)
    end)
  end
  defp digest(bytes), do: Base.encode16(:crypto.hash(:sha256, bytes), case: :lower)
end
