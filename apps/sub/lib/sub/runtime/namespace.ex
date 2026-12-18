defmodule Sub.Runtime.Namespace do
  @moduledoc false
  use GenServer
  alias Sub.Contract.Error
  alias Sub.Core
  def start_link(_), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)
  def id, do: GenServer.call(__MODULE__, :id)
  def reserve(pid, bytes), do: GenServer.call(__MODULE__, {:reserve, pid, bytes})
  def engage(pid), do: GenServer.call(__MODULE__, {:engage, pid})
  def release_unstarted(pid), do: GenServer.call(__MODULE__, {:release_unstarted, pid})
  def shrink(pid, bytes), do: GenServer.call(__MODULE__, {:shrink, pid, bytes})
  def release_terminal(pid), do: GenServer.call(__MODULE__, {:release_terminal, pid})
  @impl true
  def init(_) do
    case Core.capacity(Application.get_env(:sub, :direct_capacity)) do
      {:ok, capacity} ->
        {:ok, %{id: :crypto.strong_rand_bytes(16), slots: %{}, capacity: capacity}}

      {:error, error} ->
        {:stop, %{error | detail: %{field: :direct_capacity}}}
    end
  end

  @impl true
  def handle_call(:id, _from, s), do: {:reply, s.id, s}

  def handle_call({:reserve, pid, bytes}, _from, s) do
    charged = Enum.sum(for {_pid, {_ref, n, _active}} <- s.slots, do: n)
    active = Enum.count(s.slots, fn {_pid, {_ref, _n, state}} -> state != :inactive end)

    if active < s.capacity.max_active and map_size(s.slots) < s.capacity.max_records and
         charged + bytes <= s.capacity.bytes and
         not Map.has_key?(s.slots, pid) do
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

  def handle_call({:release_unstarted, pid}, _from, s) do
    case s.slots do
      %{^pid => {ref, _, state}} when state in [:reserved, :engaged] ->
        Process.demonitor(ref, [:flush])
        {:reply, :ok, %{s | slots: Map.delete(s.slots, pid)}}

      _ ->
        {:reply, :ok, s}
    end
  end

  def handle_call({:shrink, pid, bytes}, _from, s) do
    case s.slots do
      %{^pid => {ref, old, _active}} when bytes >= 0 and bytes <= old ->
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
        {:reply, :ok, %{s | slots: Map.delete(s.slots, pid)}}

      _ ->
        {:reply, :ok, s}
    end
  end

  @impl true
  def handle_info({:DOWN, ref, :process, pid, _}, s) do
    case s.slots do
      %{^pid => {^ref, n, :engaged}} ->
        {:noreply, put_in(s.slots[pid], {nil, n, :uncertain})}

      %{^pid => {^ref, _, _}} ->
        {:noreply, %{s | slots: Map.delete(s.slots, pid)}}

      _ ->
        {:noreply, s}
    end
  end
end
