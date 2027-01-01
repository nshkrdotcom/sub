defmodule SubCore.Effects.Slots do
  @moduledoc false
  alias SubCore.Contract.Error
  # The alias accepts one wake for the lifetime of the cell. Replacement
  # after sender death preserves it, including an already delivered wake.
  def new do
    table = :ets.new(:sub_admission, [:set, :public, write_concurrency: true])
    for slot <- SubCore.Slots.all_slots(), do: release(table, slot)
    table
  end

  def release(table, slot), do: :ets.insert(table, {slot, {:erlang.alias([:reply]), nil}, nil})

  def submit(pid, table, op, timeout) do
    at =
      case timeout do
        {:deadline, at} -> at
        ms -> now() + ms
      end

    target = :erlang.alias()

    try do
      with {:ok, ticket} <- offer(pid, table, op, at, target, nil),
           do: await(ticket, max(0, at - now()))
    after
      :erlang.unalias(target)
    end
  end

  def deadline(opts, default \\ 5000), do: SubCore.Slots.deadline(opts, now(), default)

  def async({pid, table}, op, opts) do
    with {:ok, at} <- deadline(opts),
         [] <- Keyword.keys(opts) -- [:deadline, :timeout, :trace],
         {:ok, ctx} <- trace(opts[:trace]) do
      offer(pid, table, op, at, self(), ctx)
    else
      {:error, _} = e -> e
      _ -> invalid()
    end
  end

  defdelegate trace(trace), to: SubCore.Slots

  defp invalid, do: {:error, Error.new(:invalid_spec, :validation)}
  defp now, do: System.monotonic_time(:millisecond)

  defp offer(pid, table, op, at, target, ctx) do
    true = is_pid(pid) and node(pid) == node() and :ets.info(table, :owner) == pid
    token = make_ref()
    ticket = {:sub_ticket, self(), pid, {token, mutation(op)}, at}
    from = {self(), {:async, ticket, target, ctx}}

    if Enum.any?(slots_for(op), &post(table, &1, {from, op, at})) do
      {:ok, ticket}
    else
      {:error, Error.new(:busy, :request, :safe)}
    end
  rescue
    _ in [ArgumentError, MatchError] -> {:error, Error.new(:stale_attachment, :request, :safe)}
  end

  defp mutation(op), do: SubCore.Slots.mutation(op)
  defp loss(key, reason), do: SubCore.Slots.loss(key, reason)
  defp local_wait(key), do: SubCore.Slots.local_wait(key)

  def await({:sub_ticket, caller, pid, key, at} = ticket, ms)
      when caller == self() and is_pid(pid) and is_integer(at) and is_integer(ms) and ms >= 0 do
    ref = Process.monitor(pid)

    try do
      receive do
        {:sub_reply, ^ticket, result} -> result
        {:DOWN, ^ref, :process, _, _} -> loss(key, :guardian_lost)
      after
        min(ms, max(0, at - now())) -> local_wait(key)
      end
    after
      Process.demonitor(ref, [:flush])
    end
  end

  def await(_, _), do: invalid()

  def reply({_, {:async, ticket, target, _ctx}}, result),
    do: send(target, {:sub_reply, ticket, result})

  def reply(from, result), do: GenServer.reply(from, result)

  defdelegate normalize(op), to: SubCore.Slots

  defp post(table, slot, envelope) do
    case :ets.lookup_element(table, slot, 2, nil) do
      {wake, owner} = prior ->
        row = {slot, {wake, self()}, envelope}

        if (is_nil(owner) or not Process.alive?(owner)) and
             :ets.select_replace(table, [{{slot, prior, :_}, [], [{:const, row}]}]) == 1 do
          send(wake, {:admitted, slot, wake})
          true
        else
          false
        end

      nil ->
        false
    end
  end

  def consume(s, slot, wake, admit) do
    table = s.admission

    with {^wake, owner} when is_pid(owner) <- :ets.lookup_element(table, slot, 2, nil),
         [{^slot, {^wake, caller}, {from, op, at}}] <- :ets.take(table, slot) do
      result =
        if at > now() and Process.alive?(caller) do
          admit.(s, from, slot, op, at)
        else
          release(table, slot)
          {:reply, {:error, Error.new(:timeout, :request, :safe)}, s}
        end

      case result do
        {:reply, value, next} ->
          reply(from, value)
          {:noreply, next}

        response ->
          response
      end
    else
      _ -> {:noreply, s}
    end
  end

  defp slots_for(op), do: SubCore.Slots.slots_for(op)
end
