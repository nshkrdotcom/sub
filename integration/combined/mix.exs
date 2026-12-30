Code.require_file("../../scripts/release.exs", __DIR__)

defmodule CombinedConsumer.MixProject do
  use Mix.Project

  def project do
    [
      app: :combined_consumer,
      version: "0.1.0",
      elixir: ">= 1.18.0",
      elixirc_paths: ["lib", Path.expand("../support", __DIR__)],
      deps: [
        {:sub, "~> 0.1.0", path: "../../apps/sub", env: Mix.env()},
        {:sub_remote, "~> 0.1.0", path: "../../apps/sub_remote", env: Mix.env()},
        {:sub_ind, "~> 0.1.0", path: "../../core/sub_ind", env: Mix.env()},
        {:sub_ind_local, "~> 0.1.0", path: "../../core/sub_ind_local", env: Mix.env()}
      ],
      releases: [
        combined_consumer: [
          sub_products: [:sub_core, :sub, :sub_ind, :sub_ind_local, :sub_remote],
          steps: [&SubBuild.Release.prepare!/1, :assemble, &SubBuild.Release.finish!/1]
        ]
      ]
    ]
  end

  def application, do: [extra_applications: [:logger]]
end
