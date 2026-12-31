defmodule SubInd.Runtime.Namespace do
  @moduledoc false
  use GenServer
  @start_table :sub_ind_pending_starts
  def async(at, fun, target \\ self()), do: SubInd.Runtime.Tickets.async(@start_table, at, fun, target)

  def wait(at, fun), do: SubInd.Runtime.Tickets.wait(@start_table, at, fun)

  def with_start(fun), do: SubInd.Runtime.Tickets.with_start(@start_table, fun)
  defdelegate start_config(ticket), to: SubInd.Runtime.Tickets
  defdelegate put_start(ticket, config), to: SubInd.Runtime.Tickets
  def start_link(_), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)
  @impl true
  def init(_) do
    SubInd.Runtime.Tickets.init_table(@start_table)
    {:ok, nil}
  end
end
