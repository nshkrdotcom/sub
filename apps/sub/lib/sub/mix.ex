defmodule Sub.Mix do
  @moduledoc false
  use Boundary, type: :strict, deps: [Sub, Mix], exports: []
end
