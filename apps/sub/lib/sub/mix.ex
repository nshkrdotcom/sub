defmodule Sub.Mix do
  @moduledoc false
  use Boundary,
    top_level?: true,
    type: :strict,
    deps: [Sub, Mix, SubCore.NativeCommand],
    exports: []
end
