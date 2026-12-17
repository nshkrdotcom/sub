defmodule SubBoundaryFixture.MixProject do
  use Mix.Project

  def project do
    [
      app: :sub_boundary_fixture,
      version: "0.1.0",
      elixir: ">= 1.20.0",
      compilers: [:boundary] ++ Mix.compilers(),
      deps: [{:boundary, path: System.fetch_env!("SUB_BOUNDARY_PATH"), runtime: false}]
    ]
  end
end
