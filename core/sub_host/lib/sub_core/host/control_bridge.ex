defmodule SubCore.Host.ControlBridge do
  @moduledoc false
  use GenServer
  alias SubCore.Contract.Error
  @generation {__MODULE__, :generation}

  # One finite owner for original Windows control bridges. A namespace/session
  # can own a current and one retiring bridge, charged with unresolved owners.
  def open(path, args, controller, deadline, ownership) do
    with true <- deadline > System.monotonic_time(:millisecond),
         {:ok, owner, table} <- owner(deadline),
         true <- deadline > System.monotonic_time(:millisecond),
         ticket = make_ref(),
         slot when is_integer(slot) <-
           Enum.find(0..31, &:ets.insert_new(table, {&1, ticket, self()})) do
      reply_to = :erlang.monitor(:process, owner, alias: :demonitor)

      job = %{
        path: path,
        args: args,
        controller: controller,
        deadline: deadline,
        ownership: ownership,
        caller: self(),
        reply_to: reply_to,
        ticket: ticket,
        slot: slot
      }

      send(owner, {:admit, job})

      try do
        receive do
          {:control_bridge_result, ^ticket, result} ->
            if System.monotonic_time(:millisecond) < deadline do
              result
            else
              abandon(owner, ticket)
              {:error, Error.new(:timeout, :attach, :reconcile, %{effect: :possible})}
            end

          {:DOWN, ^reply_to, :process, ^owner, _} ->
            abandon(owner, ticket)
            {:error, Error.new(:guardian_lost, :attach, :reconcile, %{effect: :possible})}
        after
          max(deadline - System.monotonic_time(:millisecond), 0) ->
            abandon(owner, ticket)
            {:error, Error.new(:timeout, :attach, :reconcile, %{effect: :possible})}
        end
      after
        Process.demonitor(reply_to, [:flush])
      end
    else
      false -> {:error, Error.new(:timeout, :attach, :safe, %{effect: :not_applied})}
      _ -> unavailable()
    end
  rescue
    ArgumentError -> unavailable()
  end

  def send_frame(%{bridge_owner: owner, bridge_ref: ticket}, bytes, deadline) do
    if System.monotonic_time(:millisecond) < deadline do
      reply = :erlang.monitor(:process, owner, alias: :demonitor)
      send(owner, {:bridge_send, self(), ticket, reply, bytes, deadline})

      try do
        receive do
          {:bridge_sent, ^ticket, result} ->
            if System.monotonic_time(:millisecond) < deadline,
              do: result,
              else: {:error, :send_uncertain}

          # The owner may have entered Port.command/3 before exiting.
          {:DOWN, ^reply, :process, ^owner, _} ->
            {:error, :send_uncertain}
        after
          max(deadline - System.monotonic_time(:millisecond), 0) ->
            {:error, :send_uncertain}
        end
      after
        Process.demonitor(reply, [:flush])
      end
    else
      {:error, :timeout}
    end
  end

  def retire(%{bridge_owner: owner, bridge_ref: ticket}) do
    send(owner, {:bridge_retire, self(), ticket})
    :ok
  end

  defp abandon(owner, ticket), do: send(owner, {:abandon, self(), ticket})

  defp owner(deadline) do
    left = deadline - System.monotonic_time(:millisecond)
    if left > 0, do: current_owner(deadline, left), else: unavailable()
  end

  defp current_owner(deadline, left) do
    case :persistent_term.get(@generation, nil) do
      nil ->
        case GenServer.start(__MODULE__, nil, name: __MODULE__, timeout: left) do
          {:ok, _} -> owner(deadline)
          {:error, {:already_started, _}} -> owner(deadline)
          _ -> unavailable()
        end

      %{owner: owner, table: table} ->
        if Process.alive?(owner), do: {:ok, owner, table}, else: unavailable()
    end
  end

  defp unavailable,
    do: {:error, Error.new(:quota_exceeded, :attach, :safe, %{effect: :not_applied})}

  @impl true
  def init(nil) do
    if :persistent_term.get(@generation, nil) == nil do
      table = :ets.new(__MODULE__, [:set, :public, {:write_concurrency, true}])
      :persistent_term.put(@generation, %{owner: self(), table: table})
      {:ok, %{table: table, jobs: %{}}}
    else
      {:stop, :original_bridge_generation_unresolved}
    end
  end

  @impl true
  def handle_info({:admit, job}, state) do
    key = job.ownership.identity
    same = Enum.count(state.jobs, fn {_, original} -> original.ownership.identity == key end)

    if :ets.lookup(state.table, job.slot) == [{job.slot, job.ticket, job.caller}] and
         not Map.has_key?(state.jobs, job.ticket) do
      if same < 2 and System.monotonic_time(:millisecond) < job.deadline do
        registry = self()

        {worker, monitor} =
          spawn_monitor(fn -> SubCore.Host.ControlBridge.Worker.run(registry, job) end)

        job =
          Map.merge(job, %{
            worker: worker,
            monitor: monitor,
            retired: false,
            down: false,
            acquired: nil
          })

        {:noreply, put_in(state.jobs[job.ticket], job)}
      else
        :ets.delete_object(state.table, {job.slot, job.ticket, job.caller})
        send(job.reply_to, {:control_bridge_result, job.ticket, unavailable()})
        {:noreply, state}
      end
    else
      {:noreply, state}
    end
  end

  def handle_info({:bridge_acquired, ticket, worker, evidence}, state) do
    case state.jobs[ticket] do
      %{worker: ^worker} = job ->
        {:noreply, put_in(state.jobs[ticket], %{job | acquired: evidence})}

      _ ->
        {:noreply, state}
    end
  end

  def handle_info({:abandon, caller, ticket}, state) do
    case state.jobs[ticket] do
      %{caller: ^caller, worker: worker} -> send(worker, {:bridge_retire, caller, ticket})
      _ -> :ok
    end

    {:noreply, state}
  end

  def handle_info({:bridge_retired, ticket, worker, evidence}, state) do
    case state.jobs[ticket] do
      %{worker: ^worker} = job ->
        {:noreply, release(put_in(state.jobs[ticket], %{job | retired: evidence}), ticket)}

      _ ->
        {:noreply, state}
    end
  end

  def handle_info({:DOWN, ref, :process, worker, reason}, state) do
    case Enum.find(state.jobs, fn {_, job} -> job.monitor == ref and job.worker == worker end) do
      {ticket, job} ->
        {:noreply, release(put_in(state.jobs[ticket], %{job | down: reason}), ticket)}

      nil ->
        {:noreply, state}
    end
  end

  def handle_info(_, state), do: {:noreply, state}

  defp release(state, ticket) do
    case state.jobs[ticket] do
      %{retired: retired, down: down} = job when retired != false and down != false ->
        :ets.delete_object(state.table, {job.slot, ticket, job.caller})
        %{state | jobs: Map.delete(state.jobs, ticket)}

      _ ->
        state
    end
  end
end
