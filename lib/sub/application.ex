defmodule Sub.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    children = [
      %{id: Sub.Runtime, start: {Sub.Runtime, :start_link, [[]]}, type: :supervisor},
      %{
        id: SubInd.Supervisor,
        start: {Supervisor, :start_link, [[], [strategy: :one_for_one, name: SubInd.Supervisor]]},
        type: :supervisor
      }
    ]

    Supervisor.start_link(children, strategy: :one_for_one, name: Sub.TopSupervisor)
  end
end
