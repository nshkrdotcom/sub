defmodule Mix.Tasks.Sub.Doctor do
  @moduledoc "Checks native build prerequisites for Sub."
  use Mix.Task
  use Boundary, classify_to: Sub.Mix
  @shortdoc "Report direct native capabilities"
  @impl true
  def run([]) do
    Mix.Task.run("compile")
    Mix.Task.run("app.config")
    {:ok, _} = Application.ensure_all_started(:crypto)
    {:ok, _} = Application.ensure_all_started(:telemetry)

    case Sub.capabilities() do
      {:ok, caps} -> Mix.shell().info(inspect(caps, pretty: true))
      {:error, e} -> Mix.raise(Exception.message(e))
    end
  end

  def run(_args), do: Mix.raise("Usage: mix sub.doctor")
end
