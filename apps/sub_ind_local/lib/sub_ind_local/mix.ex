defmodule SubIndLocal.Mix do
  @moduledoc false
  use Boundary,
    top_level?: true,
    type: :strict,
    deps: [SubIndLocal, Mix, SubCore.Host],
    exports: []
end
