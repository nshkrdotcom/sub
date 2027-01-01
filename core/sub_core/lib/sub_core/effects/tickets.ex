defmodule SubCore.Effects.Tickets do
  @moduledoc false
  alias SubCore.Contract.Error
  # Private engineering ceiling, not a native reservation or a deployment default.

  def init_table(name), do: :ets.new(name, [:named_table, :set, :public, write_concurrency: true])

  def wait(name, at, fun) do
    target = :erlang.alias()

    try do
      with {:ok, ticket} <- async(name, at, fun, target),
           do: SubCore.Effects.Slots.await(ticket, 86_400_000)
    after
      :erlang.unalias(target)
    end
  end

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

  # A transient resolver consumes one of the same 32 slots as synchronous
  # startup. Transfer before doing work so a dead endpoint cannot free a live helper.
  def async(name, at, fun, target \\ self()) do
    caller = self()

    with {:ok, {table, slot, token} = reservation} <- reserve_start(name) do
      pid =
        spawn(fn ->
          ticket = {:sub_ticket, caller, self(), token, at}

          result =
            try do
              if :ets.select_replace(table, [
                   {{slot, token, caller, nil}, [], [{{slot, token, self(), nil}}]}
                 ]) == 1 and Process.alive?(caller) and at > System.monotonic_time(:millisecond) do
                try do
                  fun.(reservation, caller)
                after
                  # Only this live resolver owns the slot. Drop potentially
                  # sensitive input before publishing its result.
                  :ets.update_element(table, slot, {4, nil})
                end
              else
                {:error, Error.new(:timeout, :spawn, :safe)}
              end
            rescue
              ArgumentError -> {:error, Error.new(:guardian_lost, :bootstrap, :reconcile)}
            end

          send(target, {:sub_reply, ticket, result})
          # Keep this row charged until the actual worker has exited. A result
          # message or caller timeout cannot make a live worker reusable.
          # The next reservation observes Process.alive?(original_owner) false.
        end)

      {:ok, {:sub_ticket, caller, pid, token, at}}
    end
  end

  defp reserve_start(name) do
    table = :ets.whereis(name)
    token = make_ref()
    caller = self()

    reserve = fn ->
      Enum.find(SubCore.Tickets.start_slots(), &:ets.insert_new(table, {&1, token, caller, nil}))
    end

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
        if Process.alive?(caller) and Process.alive?(Map.get(config, :endpoint, caller)) and
             deadline > System.monotonic_time(:millisecond),
           do: {:ok, config},
           else: :error

      _ ->
        :error
    end
  rescue
    ArgumentError -> :error
  end
end
