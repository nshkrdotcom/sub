defmodule Mix.Tasks.Sub.Recover do
  use Mix.Task
  use Boundary, classify_to: Sub.Mix
  @shortdoc "Inspect native recovery records without attaching"
  @impl true
  def run(args) do
    {opts, [], []} = OptionParser.parse(args, strict: [report: :boolean, state_dir: :string])
    unless opts[:report], do: Mix.raise("use --report for read-only recovery inspection")
    Mix.Task.run("compile")
    Mix.Task.run("app.config")
    {:ok, _} = Application.ensure_all_started(:crypto)
    {:ok, _} = Application.ensure_all_started(:telemetry)

    report(
      opts[:state_dir] || Application.get_env(:sub, :state_dir) ||
        Mix.raise("configure a recovery state directory")
    )
  end

  def report(dir) do
    case Sub.recover(state_dir: dir, read_only: true) do
      {:ok, %{entries: entries, diagnostics: diagnostics}} ->
        Mix.shell().info("Namespace accounting: #{inspect(diagnostics)}")

        Mix.shell().info(
          "Recovery evidence: #{inspect(Enum.frequencies_by(entries, & &1.outcome))}"
        )

        Enum.each(entries, fn e ->
          Mix.shell().info(
            "#{if is_binary(e.id), do: Base.encode16(e.id, case: :lower), else: e.record_key || "unknown"} #{e.outcome} #{inspect(e.reason)}"
          )
        end)

      {:error, error} ->
        Mix.raise(Exception.message(error))
    end
  end
end
