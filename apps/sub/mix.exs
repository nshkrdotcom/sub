defmodule Sub.MixProject do
  use Mix.Project

  def project do
    [
      app: :sub,
      version: "0.1.0",
      elixir: ">= 1.20.0",
      compilers: [:boundary] ++ Mix.compilers() ++ [:sub_native],
      start_permanent: Mix.env() == :prod,
      elixirc_paths: elixirc_paths(Mix.env()),
      deps: deps(),
      aliases: aliases(),
      description: "Native subprocess ownership, binary I/O and opt-in recovery for Elixir",
      source_url: "https://github.com/nshkrdotcom/sub",
      package: [
        licenses: ["MIT"],
        links: %{"GitHub" => "https://github.com/nshkrdotcom/sub"},
        files:
          ~w(lib scripts/prerequisites.exs native/Cargo.toml native/Cargo.lock native/rust-toolchain.toml .tool-versions native/crates/protocol native/crates/guardian-core native/crates/platform native/crates/ipc native/crates/spool native/crates/subd priv/native-manifest.json priv/artifacts .formatter.exs mix.exs README.md LICENSE CHANGELOG.md guides NOTICE)
      ],
      boundary: [default: [type: :strict, check: [apps: [{:mix, :runtime}]]]],
      docs: [
        main: "readme",
        extras:
          ["README.md", "CHANGELOG.md", {"LICENSE", [title: "License", filename: "license"]}] ++
            guides(),
        groups_for_extras: [
          Introduction: ["README.md"],
          Guides: ~r/^guides\//,
          Project: ["CHANGELOG.md", "LICENSE"]
        ],
        groups_for_modules: [
          "Public API": [Sub],
          "Contracts and types": ~r/^Sub\.Contract\./,
          "Developer tooling": ~r/^Mix\.Tasks\.Sub\./
        ]
      ]
    ]
  end

  def application do
    [
      mod: {Sub.Application, []},
      extra_applications: [
        :logger,
        :crypto,
        {:public_key, :optional},
        {:ssl, :optional},
        {:inets, :optional}
      ]
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp guides,
    do:
      Path.wildcard(Path.join(__DIR__, "guides/*.md"))
      |> Enum.map(&Path.relative_to(&1, __DIR__))
      |> Enum.sort()

  defp deps do
    [
      {:boundary, "~> 0.12", runtime: false},
      {:telemetry, "~> 1.0"},
      {:stream_data, "~> 1.0", only: [:dev, :test], runtime: false},
      {:ex_doc, "~> 0.40", only: :dev, runtime: false}
    ]
  end

  defp aliases do
    [
      test: [&check_prerequisites/1, "test"],
      "sub.prereqs": &check_prerequisites/1,
      "hex.build": [&validate_staging/1, "hex.build"]
    ]
  end

  defp check_prerequisites(_args) do
    Code.require_file("scripts/prerequisites.exs", __DIR__)
    Sub.Dev.Prerequisites.check!()
  end

  defp validate_staging(_args) do
    unless File.regular?(Path.join(__DIR__, "native/Cargo.lock")) and
             File.regular?(Path.join(__DIR__, "priv/native-manifest.json")) do
      Mix.raise("Build a self-contained release directory with mix sub.stage before hex.build")
    end
  end
end
