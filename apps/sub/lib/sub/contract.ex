defmodule Sub.Contract do
  @moduledoc false
  use Boundary,
    type: :strict,
    deps: [SubCore],
    exports: [
      Handle,
      SpawnSpec
    ]
end
