defmodule SubInd.Runtime.Namespace do
  @moduledoc false
  use GenServer
  @start_table :sub_ind_pending_starts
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
