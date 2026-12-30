defmodule Sub.Mix do
  @moduledoc false
  use Boundary,
    top_level?: true,
    type: :strict,
    deps: [Sub, SubInd.Local, Mix, SubCore.Host],
    exports: []
end
