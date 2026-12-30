Code.require_file("../../scripts/release.exs", __DIR__)

defmodule SubPortConsumer.MixProject do
  use Mix.Project

  def project do
    [
      app: :sub_port_consumer,
      version: "0.1.0",
      elixir: ">= 1.18.0",
      deps: [{:sub, "~> 0.1.0", path: "../../apps/sub"}],
      releases: [
        sub_port_consumer: [
          sub_products: [:sub_core, :sub, :sub_ind, :sub_ind_local],
          steps: [&SubBuild.Release.prepare!/1, :assemble, &SubBuild.Release.finish!/1]
        ]
      ]
    ]
  end

  def application, do: [extra_applications: [:logger]]
end
