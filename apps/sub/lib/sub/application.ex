defmodule Sub.Application do
  @moduledoc false
  use Application
  @impl true
  def start(_type, _args), do: Sub.Runtime.start_link([])
end
