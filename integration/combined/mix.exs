Code.require_file("../../scripts/release.exs", __DIR__)

defmodule CombinedConsumer.MixProject do
  use Mix.Project

  def project do
    [
      app: :combined_consumer,
      version: "0.1.0",
      elixir: ">= 1.18.0",
      deps: [
        {:sub, "== 0.1.0", path: "../../apps/sub", env: Mix.env()}
      ],
      releases: [
        combined_consumer: [
          sub_native: :source,
          steps: [&SubBuild.Release.prepare!/1, :assemble, &SubBuild.Release.finish!/1]
        ]
      ]
    ]
  end

  def application, do: [extra_applications: [:logger]]
end
