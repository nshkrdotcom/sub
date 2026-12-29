Code.require_file("../../scripts/release.exs", __DIR__)

defmodule CoreConsumer.MixProject do
  use Mix.Project

  def project do
    [
      app: :core_consumer,
      version: "0.1.0",
      elixir: ">= 1.18.0",
      deps: [{:sub_core, "~> 0.1.0", path: "../../core/sub_core"}],
      releases: [
        core_consumer: [
          sub_products: [:sub_core],
          steps: [&SubBuild.Release.prepare!/1, :assemble, &SubBuild.Release.finish!/1]
        ]
      ]
    ]
  end

  def application, do: [extra_applications: [:logger]]
end
