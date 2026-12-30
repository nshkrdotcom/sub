defmodule SubInd.Contract do
  @moduledoc false
  use Boundary,
    type: :strict,
    deps: [SubCore],
    exports: [
      Handle,
      RecoveryAnchor,
      SpawnSpec
    ]
end
