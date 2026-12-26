Code.require_file("../../scripts/release.exs", __DIR__)

defmodule CombinedConsumer.MixProject do
  use Mix.Project

  def project do
    [
      app: :combined_consumer,
      version: "0.1.0",
      elixir: ">= 1.20.0",
      deps: [
        {:sub, path: "../../apps/sub", env: Mix.env()},
        {:sub_ind, path: "../../apps/sub_ind", env: Mix.env()}
      ],
      releases: [
        combined_consumer: [
          steps: [&SubBuild.Release.prepare!/1, :assemble, &SubBuild.Release.finish!/1]
        ]
      ]
    ]
  end

  def application, do: [extra_applications: [:logger]]
end
