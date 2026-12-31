defmodule Sub.Runtime.Namespace do
  @moduledoc false
  use GenServer
  @start_table :sub_pending_starts
  def async(at, fun, target \\ self()), do: Sub.Runtime.Tickets.async(@start_table, at, fun, target)

  def wait(at, fun), do: Sub.Runtime.Tickets.wait(@start_table, at, fun)

  def with_start(fun), do: Sub.Runtime.Tickets.with_start(@start_table, fun)
  defdelegate start_config(ticket), to: Sub.Runtime.Tickets
  defdelegate put_start(ticket, config), to: Sub.Runtime.Tickets
  def start_link(_), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)
  def id, do: GenServer.call(__MODULE__, :id)
  @impl true
  def init(_) do
    Sub.Runtime.Tickets.init_table(@start_table)
    {:ok, :crypto.strong_rand_bytes(16)}
  end

  @impl true
  def handle_call(:id, _, id), do: {:reply, id, id}
end
