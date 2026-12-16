defmodule Sub.Mix do
  @moduledoc false
  use Boundary, type: :strict, deps: [Sub, Sub.Contract], exports: []
end
