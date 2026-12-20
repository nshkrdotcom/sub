defmodule Sub.Runtime.Namespace do
  @moduledoc false
  use GenServer
  alias Sub.Contract.Error
  alias Sub.Core
  alias Sub.Runtime.Effects
  @reservation_count {__MODULE__, :reservation_count}
  @independent_count {__MODULE__, :independent_count}
  @start_table :sub_pending_starts
  @start_slots 1..32
  # Private engineering ceiling, not a native reservation or a deployment default.
  @independent_limit 64

  # Bound concurrent spawn preparation before validation or supervisor calls.
  # The table belongs to this namespace generation. Supervisor requests carry
  # only tickets, never the validated config. Dead callers can be reclaimed
  # without transferring an old queued request to a new caller's slot.
  def with_start(fun) do
    case reserve_start() do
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

  defp reserve_start do
    table = :ets.whereis(@start_table)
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

  def start_link(_), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)
  def id, do: GenServer.call(__MODULE__, :id)
  def reserve(pid, bytes), do: GenServer.call(__MODULE__, {:reserve, pid, bytes})

  def reserve_independent(pid, config),
    do: GenServer.call(__MODULE__, {:reserve_independent, pid, config})

  def engage(pid), do: GenServer.call(__MODULE__, {:engage, pid})
  def release_unstarted(pid), do: GenServer.call(__MODULE__, {:release, pid, :reserved})
  def release_rejected(pid), do: GenServer.call(__MODULE__, {:release, pid, :engaged})
  def shrink(pid, bytes), do: GenServer.call(__MODULE__, {:shrink, pid, bytes})
  def release_terminal(pid), do: GenServer.call(__MODULE__, {:release_terminal, pid})
  @impl true
  def init(_) do
    case Core.capacity(Application.get_env(:sub, :direct_capacity)) do
      {:ok, capacity} ->
        # The count survives a supervisor/application restart in this VM.
        # A restarted namespace cannot reconstruct custody from a lost map.
        # Never clear outstanding debt based on actor death alone.
        count = reservation_count(@reservation_count)
        local_count = reservation_count(@independent_count)
        :ets.new(@start_table, [:named_table, :set, :public, write_concurrency: true])

        {:ok,
         %{
           id: :crypto.strong_rand_bytes(16),
           slots: %{},
           independent: %{},
           independent_count: local_count,
           independent_poisoned?: :atomics.get(local_count, 1) != 0,
           capacity: capacity,
           count: count,
           poisoned?: :atomics.get(count, 1) != 0
         }}

      {:error, error} ->
        {:stop, %{error | detail: %{field: :direct_capacity}}}
    end
  end

  defp reservation_count(key) do
    case :persistent_term.get(key, nil) do
      nil ->
        count = :atomics.new(1, signed: false)
        :persistent_term.put(key, count)
        count

      count ->
        count
    end
  end

  @impl true
  def handle_call(:id, _from, s), do: {:reply, s.id, s}

  def handle_call({:reserve_independent, _, _}, _from, %{independent_poisoned?: true} = s) do
    {:reply,
     {:error,
      Error.new(:namespace_unverifiable, :attach, :never, %{reason: :lost_local_client_ledger})},
     s}
  end

  def handle_call({:reserve_independent, pid, config}, _from, s) do
    if map_size(s.independent) < @independent_limit and not Map.has_key?(s.independent, pid) do
      # Charge before creating either attachment resources or a worker. The
      # worker links to the actor, not the namespace. Monitor both before the
      # actor can submit I/O. A lost local ledger fails closed in this VM;
      # it does not poison direct admission or affect native custody.
      :atomics.add(s.independent_count, 1, 1)
      actor_ref = Process.monitor(pid)
      worker = Effects.start_independent(pid, config)
      refs = %{actor: actor_ref, worker: Process.monitor(worker)}
      {:reply, {:ok, worker}, put_in(s.independent[pid], refs)}
    else
      {:reply, {:error, Error.new(:quota_exceeded, :attach, :safe)}, s}
    end
  end

  def handle_call({:reserve, _, _}, _from, %{poisoned?: true} = s) do
    {:reply,
     {:error,
      Error.new(:namespace_unverifiable, :spawn, :never, %{reason: :lost_admission_ledger})}, s}
  end

  def handle_call({:reserve, pid, bytes}, _from, s) do
    charged = Enum.sum(for {_pid, {_ref, n, _active}} <- s.slots, do: n)
    active = Enum.count(s.slots, fn {_pid, {_ref, _n, state}} -> state != :inactive end)

    if active < s.capacity.max_active and map_size(s.slots) < s.capacity.max_records and
         charged + bytes <= s.capacity.bytes and
         not Map.has_key?(s.slots, pid) do
      # Charge before returning permission to acquire native custody. A
      # crash between the counter and map update can overcharge, never erase debt.
      :atomics.add(s.count, 1, 1)
      {:reply, :ok, put_in(s.slots[pid], {Process.monitor(pid), bytes, :reserved})}
    else
      {:reply, {:error, Error.new(:quota_exceeded, :spawn, :safe)}, s}
    end
  end

  def handle_call({:engage, pid}, _from, s) do
    case s.slots do
      %{^pid => {ref, n, :reserved}} -> {:reply, :ok, put_in(s.slots[pid], {ref, n, :engaged})}
      _ -> {:reply, {:error, :invalid_reservation}, s}
    end
  end

  def handle_call({:release, pid, state}, _from, s) when state in [:reserved, :engaged] do
    case s.slots do
      %{^pid => {ref, _, ^state}} ->
        Process.demonitor(ref, [:flush])
        {:reply, :ok, retire(s, pid)}

      _ ->
        {:reply, :ok, s}
    end
  end

  def handle_call({:shrink, pid, bytes}, _from, s) do
    case s.slots do
      %{^pid => {ref, old, state}}
      when state in [:engaged, :inactive] and is_integer(bytes) and bytes >= 0 and bytes <= old ->
        {:reply, :ok, put_in(s.slots[pid], {ref, bytes, :inactive})}

      _ ->
        {:reply, :ok, s}
    end
  end

  # A successful forget retires a confirmed terminal record synchronously.
  # Uncertain acquisition or custody does not release admission on actor loss.
  def handle_call({:release_terminal, pid}, _from, s) do
    case s.slots do
      %{^pid => {ref, _, :inactive}} ->
        Process.demonitor(ref, [:flush])
        {:reply, :ok, retire(s, pid)}

      _ ->
        {:reply, :ok, s}
    end
  end

  @impl true
  def handle_info({:DOWN, ref, :process, pid, _}, s) do
    # Local credit returns only after both actor and its port-owning worker
    # have exited. It cannot alter the separate direct or native ledgers.
    case Enum.find(s.independent, fn {_actor, refs} ->
           refs.actor == ref or refs.worker == ref
         end) do
      {actor, refs} ->
        refs = if refs.actor == ref, do: %{refs | actor: nil}, else: %{refs | worker: nil}

        independent =
          if is_nil(refs.actor) and is_nil(refs.worker) do
            :atomics.sub(s.independent_count, 1, 1)
            Map.delete(s.independent, actor)
          else
            Map.put(s.independent, actor, refs)
          end

        {:noreply, %{s | independent: independent}}

      nil ->
        direct_down(s, ref, pid)
    end
  end

  defp direct_down(s, ref, pid) do
    case s.slots do
      %{^pid => {^ref, n, :engaged}} ->
        {:noreply, put_in(s.slots[pid], {nil, n, :uncertain})}

      %{^pid => {^ref, _, _}} ->
        {:noreply, retire(s, pid)}

      _ ->
        {:noreply, s}
    end
  end

  defp retire(s, pid) do
    :atomics.sub(s.count, 1, 1)
    %{s | slots: Map.delete(s.slots, pid)}
  end
end
