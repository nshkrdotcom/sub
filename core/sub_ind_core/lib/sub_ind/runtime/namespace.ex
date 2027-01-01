defmodule SubInd.Runtime.Namespace do
  @moduledoc false
  use GenServer
  @start_table :sub_ind_pending_starts
  def async(at, fun, target \\ self()),
    do: SubCore.Effects.Tickets.async(@start_table, at, fun, target)

  def wait(at, fun), do: SubCore.Effects.Tickets.wait(@start_table, at, fun)

  def with_start(fun), do: SubCore.Effects.Tickets.with_start(@start_table, fun)
  defdelegate start_config(ticket), to: SubCore.Effects.Tickets
  defdelegate put_start(ticket, config), to: SubCore.Effects.Tickets
  def start_link(_), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)
  @impl true
  def init(_) do
    SubCore.Effects.Tickets.init_table(@start_table)
    {:ok, nil}
  end
end
