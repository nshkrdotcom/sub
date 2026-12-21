defmodule SubInd.Mix do
  @moduledoc false
  use Boundary,
    top_level?: true,
    type: :strict,
    deps: [SubInd, Mix, SubCore.NativeCommand],
    exports: []
end
