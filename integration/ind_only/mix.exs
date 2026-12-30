Code.require_file("../../scripts/release.exs", __DIR__)

defmodule IndependentConsumer.MixProject do
  use Mix.Project

  def project do
    [
      app: :independent_consumer,
      version: "0.1.0",
      elixir: ">= 1.18.0",
      elixirc_paths: ["lib", Path.expand("../support", __DIR__)],
      deps: [
        {:sub_ind_core, "~> 0.1.0", path: "../../core/sub_ind_core"},
        {:sub_ind, "~> 0.1.0", path: "../../apps/sub_ind"}
      ],
      releases: [
        independent_consumer: [
          sub_products: [:sub_core, :sub_host, :sub_ind_core, :sub_ind],
          steps: [&SubBuild.Release.prepare!/1, :assemble, &SubBuild.Release.finish!/1]
        ]
      ]
    ]
  end

  def application, do: [extra_applications: [:logger]]
end
