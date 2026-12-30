defmodule SubCore.Host do
  @moduledoc false
  use Boundary,
    top_level?: true,
    type: :strict,
    deps: [SubCore],
    exports: [Artifact, NativeCommand]
end
