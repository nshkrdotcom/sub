defmodule Sub.MixProject do
  use Mix.Project

  @checkout Mix.env() != :package and
              Path.basename(Path.dirname(__DIR__)) == "apps" and
              File.regular?(Path.expand("../../build_support/native.exs", __DIR__))

  def cli, do: [preferred_envs: ["hex.build": :package, "hex.publish": :package]]

  def project do
    [
      app: :sub,
      version: "0.2.0",
      elixir: ">= 1.18.0",
      sub_source_root: if(@checkout, do: Path.expand("../..", __DIR__), else: __DIR__),
      sub_native_default: if(@checkout, do: :source, else: :prebuilt),
      elixirc_paths: elixirc_paths(Mix.env()),
      compilers: [:boundary] ++ Mix.compilers() ++ [:sub_native],
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      description:
        "Contained local and remote subprocesses with Direct and Independent custody for Elixir",
      source_url: "https://github.com/nshkrdotcom/sub",
      package: [
        licenses: ["MIT"],
        executables: bundle_executables(),
        files:
          ~w(lib assets guides mix.exs mix.lock .formatter.exs README.md CHANGELOG.md LICENSE NOTICE build_support native scripts/sign.ps1 scripts/dev.ps1 scripts/installation.ps1 scripts/release-sign.ps1 scripts/native_bundle.exs scripts/native_bundle_merge.exs scripts/rustc-sign-wrapper.rs scripts/release.exs scripts/package_witness.exs) ++
            bundle_files(),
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

  defp bundle_files do
    if File.dir?(Path.join(__DIR__, "priv/bundle")), do: ["priv/bundle"], else: []
  end

  defp bundle_executables do
    # This is container mode metadata only. Authority and semantic validation
    # stay with the pinned coordinator/native manifest owner. Project loading
    # cannot call dependencies which have not yet been resolved or compiled.
    Path.wildcard(Path.join(__DIR__, "priv/bundle/*"))
    |> Enum.filter(fn path ->
      Regex.match?(
        ~r/\Asubd(?:_ind)?-(?:x86_64|aarch64)-unknown-linux-gnu-(?:full|lean)-[0-9a-f]{64}\z/,
        Path.basename(path)
      )
    end)
    |> Enum.map(&Path.relative_to(&1, __DIR__))
    |> Enum.sort()
  end

  defp elixirc_paths(:test), do: ["lib", "test_fixtures/direct", "test_fixtures/independent"]
  defp elixirc_paths(_), do: ["lib"]

  defp guides,
    do:
      Path.wildcard(Path.join(__DIR__, "guides/*.md"))
      |> Enum.map(&Path.relative_to(&1, __DIR__))
      |> Enum.sort()

  defp family(name, path) do
    if @checkout,
      do: {name, "== 0.2.0", path: path, env: Mix.env()},
      else: {name, "== 0.2.0"}
  end

  defp deps do
    [
      family(:sub_core, "../../core/sub_core"),
      family(:sub_host, "../../core/sub_host"),
      family(:sub_agent, "../../core/sub_agent"),
      family(:sub_ind_core, "../../core/sub_ind_core"),
      {:boundary, "~> 0.12", runtime: false},
      {:telemetry, "~> 1.0"},
      {:stream_data, "~> 1.0", only: [:dev, :test], runtime: false},
      {:ex_doc, "~> 0.40", only: :dev, runtime: false}
    ]
  end
end
