defmodule Sub.MixProject do
  use Mix.Project

  def project do
    [
      app: :sub,
      version: "0.1.0",
      elixir: ">= 1.18.0",
      sub_source_root: Path.expand("../..", __DIR__),
      elixirc_paths: elixirc_paths(Mix.env()),
      compilers: [:boundary] ++ Mix.compilers() ++ [:sub_native],
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      description:
        "Contained local and remote subprocesses with Direct and Independent custody for Elixir",
      source_url: "https://github.com/nshkrdotcom/sub",
      package: [
        licenses: ["MIT"],
        files:
          ~w(lib assets guides mix.exs mix.lock .formatter.exs README.md CHANGELOG.md LICENSE NOTICE build_support native scripts/sign.ps1 scripts/dev.ps1 scripts/rustc-sign-wrapper.rs),
        links: %{"GitHub" => "https://github.com/nshkrdotcom/sub"}
      ],
      boundary: [default: [type: :strict, check: [apps: [{:mix, :runtime}]]]],
      docs: [
        main: "readme",
        logo: "assets/sub.svg",
        assets: %{"assets" => "assets"},
        source_ref: "main",
        source_url_pattern:
          "https://github.com/nshkrdotcom/sub/blob/main/apps/sub/%{path}#L%{line}",
        extras:
          ["README.md", "CHANGELOG.md", {"LICENSE", [title: "License", filename: "license"]}] ++
            guides(),
        groups_for_extras: [
          "Getting started": ["README.md"],
          Guides: ~r/^guides\//,
          Project: ["CHANGELOG.md", "LICENSE"]
        ],
        groups_for_modules: [
          "Direct API": [Sub, SubRemote],
          "Independent API": [SubInd.Local, SubIndRemote],
          "Session lifecycle": ~r/^Sub\.Contract\.(Capabilities|SpawnSpec|Handle|Status)$/
        ]
      ]
    ]
  end

  def application do
    [
      mod: {Sub.Application, []},
      extra_applications: [:logger, :crypto, :ssl]
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test_fixtures/direct", "test_fixtures/independent"]
  defp elixirc_paths(_), do: ["lib"]

  defp guides,
    do:
      Path.wildcard(Path.join(__DIR__, "guides/*.md"))
      |> Enum.map(&Path.relative_to(&1, __DIR__))
      |> Enum.sort()

  defp deps do
    [
      {:sub_core, "~> 0.1.0", path: "../../core/sub_core"},
      {:sub_host, "~> 0.1.0", path: "../../core/sub_host", env: Mix.env()},
      {:sub_agent, "~> 0.1.0", path: "../../core/sub_agent", env: Mix.env()},
      {:sub_ind_core, "~> 0.1.0", path: "../../core/sub_ind_core", env: Mix.env()},
      {:boundary, "~> 0.12", runtime: false},
      {:telemetry, "~> 1.0"},
      {:stream_data, "~> 1.0", only: [:dev, :test], runtime: false},
      {:ex_doc, "~> 0.40", only: :dev, runtime: false}
    ]
  end
end
