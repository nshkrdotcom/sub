defmodule Sub.Contract do
  @moduledoc false
  use Boundary,
    type: :strict,
    deps: [],
    exports: [
      Handle,
      SpawnSpec,
      Capabilities,
      Error,
      Event,
      Result,
      Cursor,
      Channel,
      Transport,
      ReadResult,
      WriteReceipt,
      WriteStatus,
      Status
    ]
end
