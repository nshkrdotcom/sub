Code.require_file("../../scripts/release.exs", __DIR__)

defmodule DirectRemoteConsumer.MixProject do
  use Mix.Project

  def project do
    [
      app: :direct_remote_consumer,
      version: "0.1.0",
      elixir: ">= 1.18.0",
      deps: [{:sub_remote, "~> 0.1.0", path: "../../apps/sub_remote"}],
      releases: [
        direct_remote_consumer: [
          sub_products: [:sub_core, :sub_agent, :sub_remote],
          steps: [&SubBuild.Release.prepare!/1, :assemble, &SubBuild.Release.finish!/1]
        ]
      ]
    ]
  end

  def application, do: [extra_applications: [:logger]]
end
