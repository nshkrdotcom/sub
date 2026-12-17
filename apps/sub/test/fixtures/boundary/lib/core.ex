defmodule SubBoundaryFixture.Core do
  use Boundary, top_level?: true, type: :strict, deps: [], exports: []
  def invalid, do: SubBoundaryFixture.Shell.effect()
end
