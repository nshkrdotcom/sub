defmodule SubCore.Host do
  @moduledoc false
  use Boundary,
    top_level?: true,
    type: :strict,
    deps: [SubCore, SubCore.Context],
    exports: [
      Artifact,
      NativeCommand,
      NativeManifest,
      Signature,
      DataLane,
      DataTransport,
      ControlBridge
    ]
end
