defmodule SubCore.MixProject do
  use Mix.Project

  def project do
    [
      app: :sub_core,
      version: "0.1.0",
      elixir: ">= 1.20.0",
      compilers: [:boundary] ++ Mix.compilers(),
      boundary: [default: [type: :strict]],
      deps: [
        {:telemetry, "~> 1.0"},
        {:boundary, "~> 0.12", runtime: false},
        {:stream_data, "~> 1.0", only: [:dev, :test], runtime: false}
      ]
    ]
  end

  def application, do: [extra_applications: [:crypto]]
end
