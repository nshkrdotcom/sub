defmodule Mix.Tasks.Sub.Artifacts do
  use Mix.Task
  use Boundary, classify_to: Sub.Mix
  alias Sub.Mix.Native
  @shortdoc "Verify, prefetch or retain qualified native assets"
  @impl true
  def run(args) do
    {opts, [], []} =
      OptionParser.parse(args,
        strict: [verify: :boolean, prefetch: :boolean, retain: :string, target: :string]
      )

    target = opts[:target] || Native.target!()

    unless Enum.count([opts[:verify], opts[:prefetch], opts[:retain]], & &1) == 1,
      do: Mix.raise("choose exactly one of --verify, --prefetch or --retain DIRECTORY")

    cond do
      opts[:retain] ->
        Mix.shell().info(JSON.encode!(Native.retain!(opts[:retain], target)))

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
        Mix.raise("choose --verify, --prefetch or --retain DIRECTORY [--target TRIPLE]")
    end
  end
end
