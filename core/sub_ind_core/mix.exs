defmodule SubInd.MixProject do
  use Mix.Project

  @checkout Mix.env() != :package and
              Path.basename(Path.dirname(__DIR__)) == "core" and
              File.regular?(Path.expand("../../build_support/native.exs", __DIR__))

  def cli, do: [preferred_envs: ["hex.build": :package, "hex.publish": :package]]

  def project do
    [
      app: :sub_ind_core,
      version: "0.1.0",
      elixir: ">= 1.18.0",
      compilers: [:boundary] ++ Mix.compilers(),
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      description: "Shared Independent custody engine",
      source_url: "https://github.com/nshkrdotcom/sub",
      package: [
        licenses: ["MIT"],
        files:
          ~w(lib guides mix.exs mix.lock .formatter.exs README.md CHANGELOG.md LICENSE NOTICE),
        links: %{"GitHub" => "https://github.com/nshkrdotcom/sub"}
      ],
      boundary: [default: [type: :strict, check: [apps: [{:mix, :runtime}]]]],
      docs: [
        main: "readme",
        source_ref: "main",
        source_url_pattern:
          "https://github.com/nshkrdotcom/sub/blob/main/core/sub_ind_core/%{path}#L%{line}",
        extras:
          ["README.md", "CHANGELOG.md", {"LICENSE", [title: "License", filename: "license"]}] ++
            guides(),
        groups_for_extras: [
          "Getting started": ["README.md"],
          Guides: ~r/^guides\//,
          Project: ["CHANGELOG.md", "LICENSE"]
        ],
        groups_for_modules: [
          "Public API": [SubInd, SubInd.Client],
          "Session lifecycle": ~r/^SubInd\.Contract\.(RecoveryAnchor|SpawnSpec|Handle)$/
        ]
      ]
    ]
  end

  def application do
    [
      mod: {SubInd.Application, []},
      extra_applications: [:logger, :crypto]
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test_fixtures"]
  defp elixirc_paths(_), do: ["lib"]

  defp guides,
    do:
      Path.wildcard(Path.join(__DIR__, "guides/*.md"))
      |> Enum.map(&Path.relative_to(&1, __DIR__))
      |> Enum.sort()

  defp family(name, path) do
    if @checkout,
      do: {name, "== 0.1.0", path: path, env: Mix.env()},
      else: {name, "== 0.1.0"}
  end

  defp deps do
    [
      family(:sub_core, "../../core/sub_core"),
      {:boundary, "~> 0.12", runtime: false},
      {:telemetry, "~> 1.0"},
      {:stream_data, "~> 1.0", only: [:dev, :test], runtime: false},
      {:ex_doc, "~> 0.40", only: :dev, runtime: false}
    ]
  end
end
