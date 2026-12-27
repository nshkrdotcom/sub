defmodule SubInd.MixProject do
  use Mix.Project

  def project do
    [
      app: :sub_ind,
      version: "0.1.0",
      elixir: ">= 1.18.0",
      sub_source_root: Path.expand("../..", __DIR__),
      compilers: [:boundary] ++ Mix.compilers() ++ [:sub_ind_native],
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      description: "Independent native subprocess ownership and binary I/O for Elixir",
      source_url: "https://github.com/nshkrdotcom/sub",
      package: [
        licenses: ["MIT"],
        files: ~w(lib assets guides mix.exs README.md CHANGELOG.md LICENSE NOTICE),
        links: %{"GitHub" => "https://github.com/nshkrdotcom/sub"}
      ],
      boundary: [default: [type: :strict, check: [apps: [{:mix, :runtime}]]]],
      docs: [
        main: "readme",
        logo: "assets/sub_ind.svg",
        assets: %{"assets" => "assets"},
        source_ref: "main",
        source_url_pattern:
          "https://github.com/nshkrdotcom/sub/blob/main/apps/sub_ind/%{path}#L%{line}",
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

  defp guides,
    do:
      Path.wildcard(Path.join(__DIR__, "guides/*.md"))
      |> Enum.map(&Path.relative_to(&1, __DIR__))
      |> Enum.sort()

  defp deps do
    [
      {:sub_core, path: "../../core/sub_core"},
      {:boundary, "~> 0.12", runtime: false},
      {:telemetry, "~> 1.0"},
      {:stream_data, "~> 1.0", only: [:dev, :test], runtime: false},
      {:ex_doc, "~> 0.40", only: :dev, runtime: false}
    ]
  end
end
