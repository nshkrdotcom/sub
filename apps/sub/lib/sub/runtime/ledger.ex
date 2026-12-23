defmodule Sub.Runtime.Ledger do
  @moduledoc false
  use GenServer
  alias SubCore.Contract.Error
  alias Sub.Core
  @reservation_count {__MODULE__, :reservation_count}
  def start_link(_), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)
  def reserve(pid, bytes), do: GenServer.call(__MODULE__, {:reserve, pid, bytes})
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

        {:ok,
         %{
           slots: %{},
           uncertain: %{},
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
  def handle_call(:admission, _, s) do
    rows = Map.values(s.slots)

    {:reply,
     %{
       capacity: s.capacity,
       remaining:
         if(s.poisoned?,
           do: %{active: 0, records: 0, bytes: 0},
           else: Core.remaining(s.slots, s.capacity)
         ),
       oldest_unresolved_ms:
         if(map_size(s.uncertain) > 0,
           do: System.monotonic_time(:millisecond) - Enum.min(Map.values(s.uncertain))
         ),
       safe_action:
         cond do
           s.poisoned? -> :verify_custody_before_restart
           map_size(s.uncertain) > 0 -> :inspect_unresolved
           true -> :none
         end,
       fenced?: s.poisoned?,
       outstanding: :atomics.get(s.count, 1),
       phases: Enum.frequencies_by(rows, &elem(&1, 2)),
       bytes: if(not s.poisoned?, do: Enum.sum_by(rows, &elem(&1, 1)))
     }, s}
  end

  def handle_call({:reserve, _, _}, _from, %{poisoned?: true} = s) do
    {:reply,
     {:error,
      Error.new(:namespace_unverifiable, :spawn, :never, %{reason: :lost_admission_ledger})}, s}
  end

  def handle_call({:reserve, pid, bytes}, _from, s) do
    if Core.direct?(s.slots, s.capacity, pid, bytes) do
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
    case s.slots do
      %{^pid => {^ref, n, :engaged}} ->
        {:noreply,
         put_in(s.slots[pid], {nil, n, :uncertain})
         |> put_in([:uncertain, pid], System.monotonic_time(:millisecond))}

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
