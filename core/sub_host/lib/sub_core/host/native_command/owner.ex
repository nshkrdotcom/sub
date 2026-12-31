defmodule SubCore.Host.NativeCommand.Owner do
  @moduledoc false
  use GenServer
  alias SubCore.Slots
  alias SubCore.Host.NativeCommand.Worker
  @origin {__MODULE__, :original_owner}

  # The origin survives this process. Its unexpected death fences all future
  # admission in this VM; it never starts an empty replacement debt ledger.
  def connection do
    case :persistent_term.get(@origin, nil) do
      nil ->
        case GenServer.start(__MODULE__, nil, name: __MODULE__) do
          {:ok, _} -> connection()
          {:error, {:already_started, _}} -> existing()
          _ -> {:error, :owner_unavailable}
        end
      _ -> existing()
    end
  end

  defp existing do
    case :persistent_term.get(@origin, nil) do
      {pid, table} ->
        if Process.alive?(pid) and :ets.info(table, :owner) == pid,
          do: {:ok, {pid, table}}, else: {:error, :owner_fenced}
      _ -> {:error, :owner_starting}
    end
  end

  def execute(command, deadline) do
    with {:ok, {pid, table}} <- connection() do
      operation = classify(command)
      Slots.submit(pid, table, operation, {:deadline, deadline})
    end
  end

  defp classify(%{kind: :native, args: ["independent-manage", _, _, action | _]} = command)
       when action in ["inspect", "admission", "list", "reclaim", "resume"], do: {:renew, command}
  defp classify(%{kind: :native, args: [action | _]} = command)
       when action in ["independent-claim", "independent-inspect", "independent-resolve", "independent-retire"], do: {:renew, command}
  defp classify(command), do: {:command, command}

  @impl true
  def init(nil) do
    table = Slots.new()
    # 29 ordinary cells and three protected inspection/retirement cells.
    # One-shot commands expose no stop operation, so no unreachable stop cell
    # is counted. Running, returned, retiring and unresolved commands
    # occupy the same original cell until actual worker DOWN plus disposal.
    for slot <- 30..60, do: :ets.delete(table, slot)
    :ets.delete(table, 64)
    :persistent_term.put(@origin, {self(), table})
    {:ok, %{admission: table, records: %{}, refs: %{}}}
  end

  @impl true
  def handle_info({:admitted, slot, wake}, state) do
    Slots.consume(state, slot, wake, fn current, from, selected, {_, command}, deadline ->
      grant = make_ref()
      owner = self()
      {pid, ref} = spawn_monitor(fn -> Worker.await_activation(owner, grant) end)
      record = %{slot: selected, grant: grant, worker: pid, ref: ref, from: from,
        executable: command.path, kind: command.kind, original_deadline: deadline,
        phase: :reserved, port: nil, os_pid: nil, eof: false, exit: nil, port_down: false,
        disposed: false, returned: false, observer: command.observer, seen: MapSet.new()}
      next = %{current | records: Map.put(current.records, grant, record),
        refs: Map.put(current.refs, ref, grant)}
      send(pid, {:native_command_activate, grant, command, deadline, elem(from, 0)})
      {:noreply, next}
    end)
  end

  def handle_info({:native_command_fact, grant, pid, event, facts}, state) do
    case state.records do
      %{^grant => %{worker: ^pid} = record} ->
        record = Map.merge(record, facts) |> Map.put(:phase, event)
        record = observe(record, event)
        {:noreply, %{state | records: Map.put(state.records, grant, record)}}
      _ -> {:noreply, state}
    end
  end

  def handle_info({:native_command_result, grant, pid, result}, state) do
    case state.records do
      %{^grant => %{worker: ^pid, returned: false} = record} ->
        Slots.reply(record.from, result)
        record = observe(%{record | returned: true}, :returned)
        {:noreply, %{state | records: Map.put(state.records, grant, record)}}
      _ -> {:noreply, state}
    end
  end

  def handle_info({:DOWN, ref, :process, pid, reason}, state) do
    case Map.pop(state.refs, ref) do
      {nil, _} -> {:noreply, state}
      {grant, refs} ->
        %{worker: ^pid} = record = Map.fetch!(state.records, grant)
        if record.disposed do
          _ = observe(record, :released)
          Slots.release(state.admission, record.slot)
          {:noreply, %{state | refs: refs, records: Map.delete(state.records, grant)}}
        else
          unless record.returned, do: Slots.reply(record.from, {:error, %{reason: :probe_closed, effect: :possible}})
          retained = observe(%{record | phase: {:unresolved_worker_down, exit_class(reason)}, returned: true}, :unresolved)
          {:noreply, %{state | refs: refs, records: Map.put(state.records, grant, retained)}}
        end
    end
  end
  def handle_info(_, state), do: {:noreply, state}

  defp exit_class(reason) when reason in [:normal, :shutdown, :killed], do: reason
  defp exit_class({:shutdown, _}), do: :shutdown
  defp exit_class(_), do: :abnormal

  @impl true
  def handle_call(:obligations, _, state) do
    rows = Enum.map(state.records, fn {_, row} ->
      Map.take(row, [:slot, :grant, :worker, :executable, :kind, :original_deadline, :phase,
        :os_pid, :eof, :exit, :port_down, :disposed, :returned])
    end)
    reserved = Enum.count(:ets.tab2list(state.admission), fn {_, {_, holder}, _} -> is_pid(holder) end)
    {:reply, %{limit: 32, charged: map_size(state.records) + reserved, reserved: reserved, obligations: rows}, state}
  end

  if Application.compile_env(:sub_host, :native_command_test_hook, false) do
    def handle_call({:test_release, grant}, {observer, _}, state) do
      case state.records do
        %{^grant => %{observer: ^observer, worker: worker}} ->
          send(worker, {:native_command_test_release, grant})
          {:reply, :ok, state}
        _ -> {:reply, {:error, :not_original_observer}, state}
      end
    end
    def handle_call({:test_state, grant}, {observer, _}, state) do
      case state.records do
        %{^grant => %{observer: ^observer} = record} ->
          {:reply, Map.take(record, [:worker, :slot, :phase, :eof, :exit, :port_down, :disposed, :returned]), state}
        _ -> {:reply, :retired, state}
      end
    end
    defp observe(%{observer: observer} = record, event) when is_pid(observer) do
      if MapSet.member?(record.seen, event) do
        record
      else
        send(observer, {:sub_native_command, record.grant, event,
          Map.take(record, [:worker, :slot, :os_pid, :original_deadline, :eof, :exit, :port_down, :disposed])})
        %{record | seen: MapSet.put(record.seen, event)}
      end
    end
    defp observe(record, _), do: record
  else
    defp observe(record, _), do: record
  end
end

defmodule SubCore.Host.NativeCommand.Worker do
  @moduledoc false
  alias SubCore.CommandObservation

  def await_activation(owner, grant) do
    Process.flag(:trap_exit, true)
    owner_ref = Process.monitor(owner)
    receive do
      {:native_command_activate, ^grant, command, deadline, caller} ->
        caller_ref = Process.monitor(caller)
        controller_ref = if is_pid(command.controller) and command.controller != caller,
          do: Process.monitor(command.controller)
        if now() >= deadline or not Process.alive?(caller) or
             (is_pid(command.controller) and not Process.alive?(command.controller)) do
          send(owner, {:native_command_result, grant, self(), {:error, %{reason: :probe_timeout, effect: :not_applied}}})
          send(owner, {:native_command_fact, grant, self(), :not_opened, %{disposed: true}})
        else
          open(owner, grant, owner_ref, caller_ref, controller_ref, command, deadline)
        end
      {:DOWN, ^owner_ref, :process, ^owner, _} -> :ok
    end
  end

  defp open(owner, grant, owner_ref, caller_ref, controller_ref, command, deadline) do
    send(owner, {:native_command_fact, grant, self(), :opening, %{}})
    mode = if command.kind == :external, do: [:stderr_to_stdout], else: []
    args = if command.kind == :native, do: command.args ++ ["--await-receipt"], else: command.args
    # These command programs use ordinary stdio (including PowerShell and
    # native --await-receipt). OTP's overlapped_io changes the CHILD handles
    # and requires that program to implement OVERLAPPED itself. Keep those
    # programs' ordinary handles; their finite retained BEAM worker owns the
    # Port and does not run on a protected control actor.
    options = mode ++ [:binary, :eof, :exit_status, :use_stdio, :hide,
      {:busy_limits_port, {65_536, 131_072}}, {:busy_limits_msgq, {65_536, 131_072}},
      args: args, env: command.env]
    port = Port.open({:spawn_executable, String.to_charlist(command.path)}, options)
    monitor = :erlang.monitor(:port, port)
    os_pid = case Port.info(port, :os_pid) do {:os_pid, pid} -> pid; _ -> nil end
    send(owner, {:native_command_fact, grant, self(), :opened, %{port: port, os_pid: os_pid}})
    timer = Process.send_after(self(), {:native_command_deadline, grant}, max(0, deadline - now()))
    state = %{owner: owner, grant: grant, owner_ref: owner_ref, caller_ref: caller_ref,
      controller_ref: controller_ref, port: port, monitor: monitor, timer: timer,
      observer: command.observer, test_releases: 0, observation: CommandObservation.new(command.kind, deadline, command.limit)}
    loop(state)
  rescue
    _ ->
      # Port.open or an entered driver setup failed without sufficient root
      # and pipe observations. The manager retains this original admission.
      send(owner, {:native_command_result, grant, self(), {:error, %{reason: :probe_failed, effect: :possible}}})
  end

  defp loop(%{observation: %{retired?: true}} = state) do
    Process.cancel_timer(state.timer)
    send(state.owner, {:native_command_fact, state.grant, self(), :disposed, %{disposed: true}})
    :ok
  end
  defp loop(state) do
    port = state.port
    monitor = state.monitor
    grant = state.grant
    receive do
      {^port, {:data, bytes}} -> step(state, {:data, bytes})
      {^port, :eof} -> fact(state, :eof, %{eof: true}) |> step(:eof)
      {^port, {:exit_status, code}} -> fact(state, :exit, %{exit: code}) |> step({:exit, code})
      {:DOWN, ^monitor, :port, ^port, _} -> fact(state, :port_down, %{port_down: true}) |> step(:port_down)
      {:EXIT, ^port, _} -> step(state, :port_exit)
      {:native_command_deadline, ^grant} -> step(state, :deadline)
      {:native_command_retry_receipt, ^grant} -> step(state, :retry_receipt)
      {:native_command_test_release, ^grant} -> test_release(state) |> loop()
      {:DOWN, ref, :process, _, _} when ref == state.controller_ref ->
        send(state.owner, {:native_command_result, grant, self(), {:native_command_controller_down, :shutdown}})
        step(state, :caller_down)
      {:DOWN, ref, :process, _, _} when ref == state.caller_ref ->
        fact(state, :caller_lost, %{returned: true}) |> step(:caller_down)
      {:DOWN, ref, :process, _, _} when ref == state.owner_ref -> step(state, :caller_down)
      _ -> loop(state)
    end
  end

  defp step(state, event) do
    {observation, actions} = CommandObservation.step(state.observation, event, now())
    Enum.reduce(actions, %{state | observation: observation}, &effect/2) |> loop()
  end
  defp effect({:reply, result}, state) do
    send(state.owner, {:native_command_result, state.grant, self(), result})
    state
  end
  defp effect(:receipt, state) do
    outcome = try do
      if Port.command(state.port, <<1>>, [:nosuspend]), do: :receipt_sent, else: :receipt_busy
    rescue
      ArgumentError -> :receipt_closed
    end
    {observation, actions} = CommandObservation.step(state.observation, outcome, now())
    Enum.reduce(actions, %{state | observation: observation}, &effect/2)
  end
  defp effect(:retry_receipt, state) do
    Process.send_after(self(), {:native_command_retry_receipt, state.grant}, 10)
    state
  end
  defp effect(:close, state) do
    try do Port.close(state.port) rescue ArgumentError -> :ok end
    state
  end
  defp effect(:retired, state), do: state
  defp fact(state, event, facts) do
    send(state.owner, {:native_command_fact, state.grant, self(), event, facts})
    state
  end

  if Application.compile_env(:sub_host, :native_command_test_hook, false) do
    defp test_release(%{observer: observer, test_releases: count} = state) when is_pid(observer) and count < 2 do
      _ = Port.command(state.port, <<count + 2>>, [:nosuspend])
      %{state | test_releases: count + 1}
    rescue
      ArgumentError -> state
    end
    defp test_release(state), do: state
  else
    defp test_release(state), do: state
  end
  defp now, do: System.monotonic_time(:millisecond)
end
