defmodule SubCore.Tickets do
  use Boundary, top_level?: true, type: :strict, deps: [SubCore], exports: []
  alias SubCore.Contract.Error
  @start_slots 1..32
  # Private engineering ceiling, not a native reservation or a deployment default.

  # Bound concurrent spawn preparation before validation or supervisor calls.
  # The table belongs to this namespace generation. Supervisor requests carry
  # only tickets, never the validated config. Dead callers can be reclaimed
  # without transferring an old queued request to a new caller's slot.
  def with_start(name, fun) do
    case reserve_start(name) do
      {:ok, ticket} ->
        try do
          fun.(ticket)
        after
          release_start(ticket)
        end

      {:error, _} = error ->
        error
    end
  end

  defp reserve_start(name) do
    table = :ets.whereis(name)
    token = make_ref()
    caller = self()
    reserve = fn -> Enum.find(@start_slots, &:ets.insert_new(table, {&1, token, caller, nil})) end

    slot = reserve.() || reclaim_start(table, reserve)

    if slot,
      do: {:ok, {table, slot, token}},
      else: {:error, Error.new(:busy, :spawn, :safe)}
  rescue
    ArgumentError -> {:error, Error.new(:guardian_lost, :spawn, :reconcile)}
  end

  defp reclaim_start(table, reserve) do
    for [slot, token, caller] <- :ets.match(table, {:"$1", :"$2", :"$3", :_}),
        not Process.alive?(caller) do
      delete_start({table, slot, token}, caller)
    end

    reserve.()
  end

  defp delete_start({table, slot, token}, caller) do
    :ets.select_delete(table, [{{slot, token, caller, :_}, [], [true]}])
  end

  defp release_start(ticket) do
    delete_start(ticket, self())
    :ok
  rescue
    ArgumentError -> :ok
  end

  def put_start({table, slot, token}, %{start_deadline: deadline} = config) do
    caller = self()

    case :ets.lookup(table, slot) do
      [{^slot, ^token, ^caller, nil}] ->
        if deadline > System.monotonic_time(:millisecond) do
          true = :ets.update_element(table, slot, {4, config})
          :ok
        else
          {:error, Error.new(:timeout, :spawn, :safe)}
        end

      _ ->
        {:error, Error.new(:timeout, :spawn, :safe)}
    end
  rescue
    ArgumentError -> {:error, Error.new(:guardian_lost, :spawn, :reconcile)}
  end

  def start_config({table, slot, token}) do
    case :ets.lookup(table, slot) do
      [{^slot, ^token, caller, %{start_deadline: deadline} = config}] ->
        if Process.alive?(caller) and deadline > System.monotonic_time(:millisecond),
          do: {:ok, config},
          else: :error

      _ ->
        :error
    end
  rescue
    ArgumentError -> :error
  end
end
