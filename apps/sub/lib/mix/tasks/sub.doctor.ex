defmodule Mix.Tasks.Sub.Doctor do
  use Mix.Task
  use Boundary, classify_to: Sub.Mix
  @shortdoc "Report native capabilities and recovery evidence"
  @impl true
  def run(args) do
    {opts, [], []} = OptionParser.parse(args, strict: [state_dir: :string])
    Mix.Task.run("compile")
    Mix.Task.run("app.config")
    {:ok, _} = Application.ensure_all_started(:crypto)
    {:ok, _} = Application.ensure_all_started(:telemetry)

    case Sub.capabilities() do
      {:ok, caps} -> Mix.shell().info(inspect(caps, pretty: true))
      {:error, e} -> Mix.raise(Exception.message(e))
    end

    if dir = Keyword.get(opts, :state_dir) || Application.get_env(:sub, :state_dir) do
      Mix.Tasks.Sub.Recover.report(dir)
    end
  end
end
