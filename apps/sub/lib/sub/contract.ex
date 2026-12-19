defmodule Sub.Contract do
  @moduledoc false
  use Boundary,
    type: :strict,
    deps: [],
    exports: [
      Handle,
      RecoveryAnchor,
      SpawnSpec,
      Capabilities,
      Error,
      Event,
      Result,
      Cursor,
      Channel,
      ReadResult,
      WriteReceipt,
      WriteStatus,
      Status
    ]
end
