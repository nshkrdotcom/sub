defmodule SubCore.Host.NativeCommand.Owner do
  @moduledoc false
  use GenServer

  # This is one fixed VM-local owner, not one task per incoming request. The
  # public table has exactly 32 possible keys. A lost owner permanently fences
  # its generation: a replacement owner cannot forget live native obligations.
  @generation {__MODULE__, :generation}
  @ordinary 0..23
  @progress 24..31
  @progress_commands ~w(independent-admission independent-inspect independent-claim independent-retire bridge-stop)

  def run(kind, path, args, deadline, opts) do
    now = System.monotonic_time(:millisecond)

    with :ok <- validate(kind, path, args, deadline, opts, now),
         {:ok, owner, table} <- owner(deadline),
         :ok <- validate_end(deadline),
         {:ok, slot, ticket} <- reserve(table, kind, args) do
      caller = self()
      reply_to = :erlang.alias()

      job = %{
        kind: kind,
        path: path,
        args: args,
        deadline: deadline,
        opts: opts,
        slot: slot,
        ticket: ticket,
        caller: caller,
        reply_to: reply_to
      }

      send(owner, {:admit, job})

      try do
        await(owner, ticket, deadline)
      after
        :erlang.unalias(reply_to)
      end
    end
  end

  defp validate(kind, path, args, deadline, opts, now) do
    cond do
      not is_integer(deadline) or deadline <= now ->
        failure(:probe_timeout, :not_applied)

      deadline - now > 60_000 ->
        failure(:probe_budget, :not_applied)

      kind not in [:native, :external] or not is_binary(path) or Path.type(path) != :absolute ->
        failure(:probe_options, :not_applied)

      not is_list(args) or length(args) > 256 or
          not Enum.all?(
            args,
            &(is_binary(&1) and byte_size(&1) <= 65_536 and
                  :binary.match(&1, <<0>>) == :nomatch)
          ) ->
        failure(:probe_options, :not_applied)

      Enum.reduce(args, 0, &(byte_size(&1) + &2)) > 1_048_576 ->
        failure(:probe_options, :not_applied)

      not Keyword.keyword?(opts) or
          Enum.any?(Keyword.keys(opts), &(&1 not in [:max_bytes, :controller, :env, :observer])) ->
        failure(:probe_options, :not_applied)

      not is_integer(Keyword.get(opts, :max_bytes, 65_536)) or
          Keyword.get(opts, :max_bytes, 65_536) not in 1..1_048_576 ->
        failure(:probe_options, :not_applied)

      not valid_environment?(Keyword.get(opts, :env, [])) ->
        failure(:probe_options, :not_applied)

      not valid_pid?(Keyword.get(opts, :controller)) or
          not valid_pid?(Keyword.get(opts, :observer)) ->
        failure(:probe_options, :not_applied)

      true ->
        :ok
    end
  end

  defp valid_pid?(pid), do: is_nil(pid) or is_pid(pid)

  defp valid_environment?(pairs) when is_list(pairs) and length(pairs) <= 256 do
    Enum.all?(pairs, fn
      {key, value} when is_binary(key) and is_binary(value) ->
        byte_size(key) in 1..4096 and byte_size(value) <= 65_536 and
          :binary.match(key, [<<0>>, "="]) == :nomatch and :binary.match(value, <<0>>) == :nomatch

      {key, false} when is_binary(key) ->
        byte_size(key) in 1..4096 and :binary.match(key, [<<0>>, "="]) == :nomatch

      _ ->
        false
    end)
  end

  defp valid_environment?(_), do: false

  defp validate_end(deadline) do
    if System.monotonic_time(:millisecond) < deadline,
      do: :ok,
      else: failure(:probe_timeout, :not_applied)
  end

  defp owner(deadline) do
    left = deadline - System.monotonic_time(:millisecond)
    if left > 0, do: current_owner(deadline, left), else: failure(:probe_timeout, :not_applied)
  end

  defp current_owner(deadline, left) do
    case :persistent_term.get(@generation, nil) do
      nil ->
        case GenServer.start(__MODULE__, nil, name: __MODULE__, timeout: left) do
          {:ok, _} -> owner(deadline)
          {:error, {:already_started, _}} -> owner(deadline)
          _ -> failure(:probe_owner_lost, :not_applied)
        end

      %{owner: owner, table: table} ->
        if Process.alive?(owner),
          do: {:ok, owner, table},
          else: failure(:probe_owner_lost, :not_applied)
    end
  end

  defp reserve(table, kind, args) do
    slots = if kind == :native and progress?(args), do: @progress, else: @ordinary
    ticket = make_ref()

    case Enum.find(slots, &:ets.insert_new(table, {&1, ticket, self()})) do
      nil -> failure(:probe_capacity, :not_applied)
      slot -> {:ok, slot, ticket}
    end
  rescue
    ArgumentError -> failure(:probe_owner_lost, :not_applied)
  end

  defp progress?(["independent-manage", _path, _namespace, action | _]),
    do: action in ~w(list admission inspect reclaim resume)

  defp progress?([command | _]), do: command in @progress_commands
  defp progress?(_), do: false

  defp await(owner, ticket, deadline) do
    monitor = Process.monitor(owner)

    result =
      receive do
        {:native_command, ^ticket, result} ->
          if System.monotonic_time(:millisecond) < deadline,
            do: result,
            else: failure(:probe_timeout, :possible)

        {:DOWN, ^monitor, :process, ^owner, _} ->
          failure(:probe_owner_lost, :possible)
      after
        max(deadline - System.monotonic_time(:millisecond), 0) ->
          failure(:probe_timeout, :possible)
      end

    Process.demonitor(monitor, [:flush])
    result
  end

  @impl true
  def init(nil) do
    if :persistent_term.get(@generation, nil) == nil do
      table = :ets.new(__MODULE__, [:set, :public, {:write_concurrency, true}])
      :persistent_term.put(@generation, %{owner: self(), table: table, generation: make_ref()})
      {:ok, %{table: table, jobs: %{}}}
    else
      {:stop, :original_generation_unresolved}
    end
  end

  @impl true
  def handle_info({:admit, job}, state) do
    %{slot: slot, ticket: ticket, caller: caller} = job

    if :ets.lookup(state.table, slot) == [{slot, ticket, caller}] and
         not Map.has_key?(state.jobs, ticket) do
      if System.monotonic_time(:millisecond) >= job.deadline do
        send(job.reply_to, {:native_command, ticket, failure(:probe_timeout, :not_applied)})
        :ets.delete_object(state.table, {slot, ticket, caller})
        {:noreply, state}
      else
        owner = self()

        {worker, monitor} =
          spawn_monitor(fn -> SubCore.Host.NativeCommand.Worker.run(owner, job) end)

        entry =
          Map.merge(job, %{
            worker: worker,
            monitor: monitor,
            retired: false,
            down: false,
            acquired: nil
          })

        {:noreply, put_in(state.jobs[ticket], entry)}
      end
    else
      {:noreply, state}
    end
  end

  def handle_info({:command_acquired, ticket, worker, evidence}, state) do
    case state.jobs[ticket] do
      %{worker: ^worker} = job ->
        {:noreply, put_in(state.jobs[ticket], %{job | acquired: evidence})}

      _ ->
        {:noreply, state}
    end
  end

  def handle_info({:command_result, ticket, worker, result}, state) do
    case state.jobs[ticket] do
      %{worker: ^worker, reply_to: reply_to} -> send(reply_to, {:native_command, ticket, result})
      _ -> :ok
    end

    {:noreply, state}
  end

  def handle_info({:command_retired, ticket, worker, evidence}, state) do
    case state.jobs[ticket] do
      %{worker: ^worker} = job ->
        state = put_in(state.jobs[ticket], %{job | retired: evidence})
        {:noreply, release(state, ticket)}

      _ ->
        {:noreply, state}
    end
  end

  def handle_info({:DOWN, monitor, :process, worker, reason}, state) do
    case Enum.find(state.jobs, fn {_, job} -> job.monitor == monitor and job.worker == worker end) do
      {ticket, job} ->
        state = put_in(state.jobs[ticket], %{job | down: {reason, worker}})
        {:noreply, release(state, ticket)}

      nil ->
        {:noreply, state}
    end
  end

  def handle_info(_, state), do: {:noreply, state}

  defp release(state, ticket) do
    case state.jobs[ticket] do
      %{retired: retired, down: down} = job when retired != false and down != false ->
        :ets.delete_object(state.table, {job.slot, ticket, job.caller})
        observe(job, :retired, %{native: retired, worker_down: down})
        %{state | jobs: Map.delete(state.jobs, ticket)}

      _ ->
        state
    end
  end

  def observe(job, event, evidence) do
    case Keyword.get(job.opts, :observer) do
      pid when is_pid(pid) -> send(pid, {:native_command_ownership, job.ticket, event, evidence})
      _ -> :ok
    end
  end

  defp failure(reason, effect), do: {:error, %{reason: reason, effect: effect}}
end
