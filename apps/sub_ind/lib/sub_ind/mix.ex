defmodule SubInd.Local.Mix do
  @moduledoc false
  use Boundary,
    top_level?: true,
    type: :strict,
    deps: [SubInd.Local, Mix, SubCore.Host],
    exports: []
end
