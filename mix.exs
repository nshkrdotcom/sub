defmodule Sub.Workspace.MixProject do
  use Mix.Project

  def project do
    [
      app: :sub_workspace,
      version: "0.1.0",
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
        # Active qualification-only consumers: integration/{core_only,direct_remote,remote_only,ind_only,port_only}.
        # Active isolated fixture: apps/sub/test_fixtures/boundary.
        # No future Mix projects are selected.
        projects: [
          "core/sub_core",
          "core/sub_host",
          "core/sub_agent",
          "apps/sub_remote",
          "apps/sub",
          "core/sub_ind_core",
          "apps/sub_ind",
          "apps/sub_ind_remote",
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
