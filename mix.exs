defmodule Sub.Workspace.MixProject do
  use Mix.Project

  def project do
    System.put_env("SUB_DEPENDENCIES", "checkout")

    [
      app: :sub_workspace,
      version: "0.2.0",
      elixir: ">= 1.18.0",
      elixirc_paths: [],
      deps: [{:blitz, "== 0.5.0", only: [:dev, :test], runtime: false}],
      aliases: [
        qualify: ["cmd elixir scripts/qualify.exs all"],
        setup: ["deps.get", "blitz.workspace deps_get"],
        test: ["blitz.workspace test"],
        ci: [
          "blitz.workspace deps_get",
          "format --check-formatted",
          "blitz.workspace format",
          "blitz.workspace test"
        ]
      ],
      blitz_workspace: [
        root: __DIR__,
        # Active qualification-only consumers: integration/{local_consumer,remote_only}.
        # Active isolated fixture: apps/sub/test_fixtures/boundary.
        projects: [
          "core/sub_core",
          "core/sub_host",
          "core/sub_agent",
          "core/sub_ind_core",
          "apps/sub",
          "integration/combined"
        ],
        tasks: [
          deps_get: [args: ["deps.get", "--check-locked"], preflight?: false],
          format: [args: ["format", "--check-formatted"]],
          test: [args: ["test", "--warnings-as-errors"], mix_env: "test"]
        ]
      ]
    ]
  end
end
