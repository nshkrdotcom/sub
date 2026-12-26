Code.require_file("../../scripts/release.exs", __DIR__)

defmodule IndependentConsumer.MixProject do
  use Mix.Project

  def project do
    [
      app: :independent_consumer,
      version: "0.1.0",
      elixir: ">= 1.20.0",
      deps: [{:sub_ind, path: "../../apps/sub_ind"}],
      releases: [
        independent_consumer: [
          steps: [&SubBuild.Release.prepare!/1, :assemble, &SubBuild.Release.finish!/1]
        ]
      ]
    ]
  end

  def application, do: [extra_applications: [:logger]]
end
