defmodule SubBoundaryFixture.Core do
  @moduledoc false
  use Boundary, top_level?: true, type: :strict, deps: [], exports: []
  def invalid, do: SubBoundaryFixture.Shell.effect()
end
