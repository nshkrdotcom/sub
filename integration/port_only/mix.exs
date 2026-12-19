defmodule SubPortConsumer.MixProject do
  use Mix.Project

  def project do
    [
      app: :sub_port_consumer,
      version: "0.1.0",
      elixir: ">= 1.20.0",
      deps: [{:sub, path: "../../apps/sub"}],
      releases: [
        sub_port_consumer: [steps: [&prepare_native/1, :assemble, &finish_native/1]]
      ]
    ]
  end

  def application, do: [extra_applications: [:logger]]

  defp prepare_native(release) do
    Code.require_file("../../apps/sub/scripts/release.exs", __DIR__)
    apply(Sub.Dev.Release, :prepare!, [release])
  end

  defp finish_native(release), do: apply(Sub.Dev.Release, :finish!, [release])
end
