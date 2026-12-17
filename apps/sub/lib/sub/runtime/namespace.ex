defmodule Sub.Runtime.Namespace do
  @moduledoc false
  use GenServer
  alias Sub.Contract.Error
  @budget 2 * 1024 * 1024 * 1024
  @slots 32
  def start_link(_), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)
  def id, do: GenServer.call(__MODULE__, :id)
  def reserve(pid, bytes), do: GenServer.call(__MODULE__, {:reserve, pid, bytes})
  def shrink(pid, bytes), do: GenServer.cast(__MODULE__, {:shrink, pid, bytes})
  @impl true
  def init(_), do: {:ok, %{id: :crypto.strong_rand_bytes(16), slots: %{}}}
  @impl true
  def handle_call(:id, _from, s), do: {:reply, s.id, s}

  def handle_call({:reserve, pid, bytes}, _from, s) do
    charged = Enum.sum(for {_pid, {_ref, n}} <- s.slots, do: n)

    if map_size(s.slots) < @slots and charged + bytes <= @budget do
      {:reply, :ok, put_in(s.slots[pid], {Process.monitor(pid), bytes})}
    else
      {:reply, {:error, Error.new(:quota_exceeded, :spawn, :safe)}, s}
    end
  end

  @impl true
  def handle_cast({:shrink, pid, bytes}, s) do
    case s.slots do
      %{^pid => {ref, old}} when bytes >= 0 and bytes <= old ->
        {:noreply, put_in(s.slots[pid], {ref, bytes})}

      _ ->
        {:noreply, s}
    end
  end

  @impl true
  def handle_info({:DOWN, ref, :process, pid, _}, s) do
    case s.slots do
      %{^pid => {^ref, _}} -> {:noreply, %{s | slots: Map.delete(s.slots, pid)}}
      _ -> {:noreply, s}
    end
  end
end
