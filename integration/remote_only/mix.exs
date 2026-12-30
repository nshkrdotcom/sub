Code.require_file("../../scripts/release.exs", __DIR__)

defmodule RemoteConsumer.MixProject do
  use Mix.Project

  def project do
    [
      app: :remote_consumer,
      version: "0.1.0",
      elixir: ">= 1.18.0",
      deps: [{:sub_ind_remote, "~> 0.1.0", path: "../../apps/sub_ind_remote"}],
      releases: [
        remote_consumer: [
          sub_products: [:sub_core, :sub_agent, :sub_ind_core, :sub_ind_remote],
          steps: [&SubBuild.Release.prepare!/1, :assemble, &SubBuild.Release.finish!/1]
        ]
      ]
    ]
  end

  def application, do: [extra_applications: [:logger]]
end
