defmodule SubBoundaryFixture.Shell do
  use Boundary, top_level?: true, type: :strict, deps: [], exports: []
  def effect, do: :ok
end
