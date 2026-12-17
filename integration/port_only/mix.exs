defmodule SubPortConsumer.MixProject do
  use Mix.Project

  def project do
    [
      app: :sub_port_consumer,
      version: "0.1.0",
      elixir: ">= 1.20.0",
      deps: [{:sub, path: System.get_env("SUB_CONSUMER_DEP", "../../apps/sub")}]
    ]
  end

  def application, do: [extra_applications: [:logger]]
end
