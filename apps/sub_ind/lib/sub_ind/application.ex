defmodule SubInd.Application do
  @moduledoc false
  use Application
  @impl true
  def start(_type, _args), do: SubInd.Runtime.start_link([])
end
