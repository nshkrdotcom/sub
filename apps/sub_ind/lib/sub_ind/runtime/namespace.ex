defmodule SubInd.Runtime.Namespace do
  @moduledoc false
  use GenServer
  @start_table :sub_ind_pending_starts
  def async(at, fun, target \\ self()), do: SubCore.Tickets.async(@start_table, at, fun, target)

  def wait(at, fun) do
    target = :erlang.alias()

    try do
      with {:ok, ticket} <- async(at, fun, target), do: SubCore.Slots.await(ticket, 86_400_000)
    after
      :erlang.unalias(target)
    end
  end

  def with_start(fun), do: SubCore.Tickets.with_start(@start_table, fun)
  defdelegate start_config(ticket), to: SubCore.Tickets
  defdelegate put_start(ticket, config), to: SubCore.Tickets
  def start_link(_), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)
  @impl true
  def init(_) do
    :ets.new(@start_table, [:named_table, :set, :public, write_concurrency: true])
    {:ok, nil}
  end
end
