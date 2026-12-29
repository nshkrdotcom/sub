defmodule SubCore.Session do
  @moduledoc false
  use Boundary, top_level?: true, type: :strict, deps: [SubCore.Slots], exports: []
  alias SubCore.Slots

  # Only the next demand may acknowledge a delivered cursor. A reader never
  # owns the session, so halting needs no teardown or implicit final ACK.
  def stream({:error, _} = error, _, _), do: [error]

  def stream({:ok, opts}, read, ack) do
    start = Keyword.get(opts, :cursor, 0)
    auto = opts[:ack] == :on_next
    limits = Keyword.take(opts, [:max_bytes, :timeout])

    Stream.unfold({start, false}, fn
      :done ->
        nil

      {cursor, acknowledge?} ->
        with :ok <- acknowledge(acknowledge?, ack, cursor),
             {:ok, item} <- read.(cursor, limits) do
          {item, if(item.eof?, do: :done, else: {item.next_cursor, auto})}
        else
          {:error, _} = error -> {error, :done}
        end
    end)
  end

  defp acknowledge(false, _, _), do: :ok
  defp acknowledge(true, ack, cursor), do: ack.(cursor)

  def admit(s, {caller, _} = from, slot, op, deadline) do
    id = make_ref()
    mon = Process.monitor(caller)

    timer =
      Process.send_after(
        self(),
        {:call_expired, id},
        max(0, deadline - System.monotonic_time(:millisecond))
      )

    record = %{
      from: from,
      slot: slot,
      mon: mon,
      timer: timer,
      operation: operation_name(op),
      started: System.monotonic_time()
    }

    s = %{
      s
      | calls: Map.put(s.calls, id, record),
        watchers: Map.put(s.watchers, mon, {:caller, id})
    }

    {s, id}
  end

  def interpret({:reply, id, result}, s), do: reply(s, id, result)
  def interpret({:finish, id, result}, s), do: s |> reply(id, result) |> release(id)
  def interpret({:release, id}, s), do: release(s, id)

  def interpret({:schedule, input, delay}, s) do
    s = interpret({:cancel_timer, input}, s)
    ref = :erlang.start_timer(delay, self(), {:client_timer, input})
    %{s | timers: Map.put(s.timers, input, ref)}
  end

  def interpret({:cancel_timer, input}, s) do
    {ref, timers} = Map.pop(s.timers, input)
    if ref, do: Process.cancel_timer(ref)
    %{s | timers: timers}
  end

  def interpret({:watch_owner, owner, token}, s) do
    s = unwatch(s, s.owner_ref)
    ref = if owner, do: Process.monitor(owner)
    watchers = if ref, do: Map.put(s.watchers, ref, {:owner, token}), else: s.watchers
    %{s | owner_ref: ref, watchers: watchers}
  end

  def interpret({:watch_monitor, ref, pid}, s) do
    {:ok, _} = Registry.register(s.registry, {:monitor, ref}, s.client.handle)
    mon = Process.monitor(pid)

    %{
      s
      | subscribers: Map.put(s.subscribers, ref, mon),
        watchers: Map.put(s.watchers, mon, {:subscriber, ref})
    }
  end

  def interpret({:unwatch_monitor, ref}, s) do
    Registry.unregister(s.registry, {:monitor, ref})
    {mon, subscribers} = Map.pop(s.subscribers, ref)
    unwatch(%{s | subscribers: subscribers}, mon)
  end

  def interpret({:notify, ref, pid, seq, event}, s) do
    send(pid, {:sub, ref, s.client.handle.id, seq, event})
    s
  end

  def interpret({:telemetry, event, measurements, metadata}, s) do
    :telemetry.execute(event, measurements, metadata)
    s
  end

  defp reply(s, id, result) do
    case s.calls do
      %{^id => %{from: from} = record} when not is_nil(from) ->
        Slots.reply(from, result)

        if record.operation not in [:read, :write, :ack, :op_status, :status] do
          :telemetry.execute(
            [s.product, :operation, :stop],
            %{duration: System.monotonic_time() - record.started},
            %{
              operation: record.operation,
              status: if(match?({:error, _}, result), do: :error, else: :ok),
              lifetime: s.client.lifetime
            }
          )
        end

        s = unwatch(s, record.mon)
        Process.cancel_timer(record.timer)
        put_in(s.calls[id].from, nil)

      _ ->
        s
    end
  end

  defp release(s, id) do
    case Map.pop(s.calls, id) do
      {nil, _} ->
        s

      {record, calls} ->
        Process.cancel_timer(record.timer)
        Slots.release(s.admission, record.slot)
        unwatch(%{s | calls: calls}, record.mon)
    end
  end

  defp unwatch(s, nil), do: s

  defp unwatch(s, ref) do
    Process.demonitor(ref, [:flush])
    %{s | watchers: Map.delete(s.watchers, ref)}
  end

  defp operation_name(t) when is_tuple(t), do: elem(t, 0)
  defp operation_name(a), do: a
end
