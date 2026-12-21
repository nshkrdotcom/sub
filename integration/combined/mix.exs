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
        combined_consumer: [steps: [&prepare_native/1, :assemble, &finish_native/1]]
      ]
    ]
  end

  def application, do: [extra_applications: [:logger]]

  defp prepare_native(release) do
    Code.require_file("../../scripts/release.exs", __DIR__)
    apply(SubBuild.Release, :prepare!, [release])
  end

  defp finish_native(release), do: apply(SubBuild.Release, :finish!, [release])
end
