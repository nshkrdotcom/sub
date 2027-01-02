defmodule SubCore.MixProject do
  use Mix.Project

  def project do
    [
      app: :sub_core,
      version: "0.1.0",
      elixir: ">= 1.18.0",
      compilers: [:boundary] ++ Mix.compilers(),
      boundary: [default: [type: :strict]],
      description: "Shared contracts and deterministic client decisions for Sub",
      source_url: "https://github.com/nshkrdotcom/sub",
      package: [
        licenses: ["MIT"],
        files: ~w(lib mix.exs mix.lock .formatter.exs README.md LICENSE NOTICE),
        links: %{"GitHub" => "https://github.com/nshkrdotcom/sub"}
      ],
      docs: [main: "readme", extras: ["README.md", "LICENSE"]],
      deps: [
        {:telemetry, "~> 1.0"},
        {:boundary, "~> 0.12", runtime: false},
        {:stream_data, "~> 1.0", only: [:dev, :test], runtime: false},
        {:ex_doc, "~> 0.40", only: :dev, runtime: false}
      ]
    ]
  end

  def application, do: [extra_applications: [:crypto]]
end
