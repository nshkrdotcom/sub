defmodule SubCore.Slots do
  use Boundary, top_level?: true, type: :strict, deps: [SubCore], exports: []
  alias SubCore.Contract.Error
  @ordinary_slots 1..60
  @progress_slots 61..63
  @stop_slot 64
  # Each slot is either an unclaimed request {slot, token, caller, deadline, op}
  # or an actor-owned reservation {slot, token}. Only the session removes rows.
  # The mailbox carries tokens, not request payloads. A dead submitter cannot
  # strand an anonymous credit: the next demand can reap its unclaimed row.
  def submit(pid, table, op, timeout) do
    deadline =
      case timeout do
        {:deadline, at} -> at
        ms -> System.monotonic_time(:millisecond) + ms
      end

    token = make_ref()
    slots = slots_for(op)

    slot = reserve_slot(table, slots, token, deadline, op)

    slot =
      if is_nil(slot) and reclaimable(table) != [] do
        :ok = GenServer.call(pid, :reap_admission, remaining(deadline))
        reserve_slot(table, slots, token, deadline, op)
      else
        slot
      end

    if slot do
      GenServer.call(pid, {:admitted, slot, token}, remaining(deadline))
    else
      {:error, Error.new(:busy, :request, :safe)}
    end
  rescue
    ArgumentError -> {:error, Error.new(:guardian_lost, :request, :reconcile)}
  catch
    :exit, {:timeout, _} -> {:error, Error.new(:timeout, :request, :reconcile)}
    :exit, _ -> {:error, Error.new(:guardian_lost, :request, :reconcile)}
  end

  defp remaining(deadline), do: max(1, deadline - System.monotonic_time(:millisecond) + 1000)

  defp reserve_slot(table, slots, token, deadline, op) do
    Enum.find(slots, fn slot ->
      :ets.insert_new(table, {slot, token, self(), deadline, op})
    end)
  end

  # Keep one stop-only slot even if both ordinary and progress calls fill up.
  # Progress calls can also use ordinary capacity, but never the stop slot.
  defp slots_for({:control, kind, _}) when kind in [:kill, :cancel],
    do: [@stop_slot | Enum.to_list(1..63)]

  defp slots_for(op) do
    if progress?(op),
      do: Enum.to_list(@progress_slots) ++ Enum.to_list(@ordinary_slots),
      else: @ordinary_slots
  end

  defp progress?({:control, :interrupt, _}), do: true
  defp progress?({:ack, _, _}), do: true
  defp progress?({:ack_monitor, _, _}), do: true
  defp progress?({:demonitor, _}), do: true
  defp progress?({:close_stdin, _}), do: true
  defp progress?(:forget), do: true
  defp progress?(_), do: false

  defp reclaimable(table) do
    now = System.monotonic_time(:millisecond)

    # Project metadata only; do not copy unclaimed binary payloads into the actor.
    for [slot, caller, deadline] <- :ets.match(table, {:"$1", :_, :"$2", :"$3", :_}),
        deadline <= now or not Process.alive?(caller),
        do: slot
  end

  def reap(table) do
    Enum.each(reclaimable(table), &:ets.delete(table, &1))
  end
end
