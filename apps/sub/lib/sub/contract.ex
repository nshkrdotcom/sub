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
      Bootstrap,
      Clock,
      IdSource,
      ReadResult,
      WriteReceipt,
      WriteStatus,
      Status,
      RecoveryEntry,
      RecoveryReport,
      Stats
    ]
end
