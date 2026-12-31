defmodule SubCore.Host do
  @moduledoc false
  use Boundary,
    top_level?: true,
    type: :strict,
    deps: [SubCore, SubCore.Context, SubCore.Slots],
    exports: [Artifact, NativeCommand, NativeManifest, Signature, DataLane, DataTransport]
end
