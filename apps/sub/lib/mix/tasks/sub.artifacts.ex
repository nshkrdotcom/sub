defmodule Mix.Tasks.Sub.Artifacts do
  use Mix.Task
  use Boundary, classify_to: Sub.Mix
  alias Sub.Mix.Native
  @shortdoc "Verify or prefetch qualified native assets"
  @impl true
  def run(args) do
    {opts, [], []} =
      OptionParser.parse(args,
        strict: [verify: :boolean, prefetch: :boolean, target: :string]
      )

    target = opts[:target] || Native.target!()

    unless Enum.count([opts[:verify], opts[:prefetch]], & &1) == 1,
      do: Mix.raise("choose exactly one of --verify or --prefetch")

    cond do
      opts[:prefetch] ->
        Native.prefetch!(target)
        Mix.shell().info("Verified native asset for #{target}")

      opts[:verify] ->
        if Native.mode() == "source" do
          Mix.Task.run("app.start")

          case Sub.capabilities() do
            {:ok, caps} -> Mix.shell().info(inspect(caps))
            {:error, e} -> Mix.raise(Exception.message(e))
          end
        else
          Native.fetch!(target)
          Mix.shell().info("Verified native asset for #{target}")
        end

      true ->
        Mix.raise("choose --verify or --prefetch [--target TRIPLE]")
    end
  end
end
