defmodule SubPortConsumer do
  @moduledoc "Independent port-only consumer and release entrypoint."
  def run(executable, args), do: Sub.run(executable, args)
end
