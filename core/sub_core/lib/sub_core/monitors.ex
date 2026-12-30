defmodule SubCore.Monitors do
  @moduledoc false
  alias SubCore.Contract.{Error, Event}

  def subscribe(monitors, ref, pid, snapshot) when map_size(monitors) < 64 do
    m = %{pid: pid, seq: snapshot.event_seq, outstanding: true, pending: nil}
    event = %Event{tag: :snapshot, snapshot: snapshot}

    {:ok, Map.put(monitors, ref, m),
     [{:watch_monitor, ref, pid}, {:notify, ref, pid, m.seq, event}]}
  end

  def subscribe(_, _, _, _), do: {:error, Error.new(:busy, :monitor, :safe)}

  def acknowledge(monitors, ref, pid, seq) do
    case monitors do
      %{^ref => %{pid: ^pid, seq: ^seq, outstanding: true} = m} ->
        {m, effects} =
          case m.pending do
            {next, event} -> deliver(ref, m, next, event)
            nil -> {%{m | outstanding: false}, []}
          end

        {:ok, Map.put(monitors, ref, m), effects}

      _ ->
        {:error, Error.new(:invalid_spec, :monitor)}
    end
  end

  def remove(monitors, ref, pid) do
    case monitors do
      %{^ref => %{pid: ^pid}} -> {Map.delete(monitors, ref), [{:unwatch_monitor, ref}]}
      _ -> {monitors, []}
    end
  end

  def notify(monitors, seq, event) do
    Enum.reduce(monitors, {%{}, []}, fn {ref, m}, {updated, effects} ->
      latest =
        case m.pending do
          {pending, _} -> max(pending, m.seq)
          nil -> m.seq
        end

      {m, next} =
        cond do
          seq <= latest ->
            {m, []}

          not m.outstanding ->
            deliver(ref, m, seq, event)

          is_nil(m.pending) or event.tag == :finalized ->
            {%{m | pending: {seq, event}}, []}

          match?({_, %Event{tag: :finalized}}, m.pending) ->
            {m, []}

          true ->
            coalesced = %Event{
              tag: :monitor_overrun,
              snapshot: event.snapshot,
              detail: %{latest_tag: event.tag}
            }

            {%{m | pending: {seq, coalesced}}, []}
        end

      {Map.put(updated, ref, m), next ++ effects}
    end)
  end

  defp deliver(ref, m, seq, event),
    do: {%{m | seq: seq, outstanding: true, pending: nil}, [{:notify, ref, m.pid, seq, event}]}
end
