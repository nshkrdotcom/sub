defmodule SubCore do
  @moduledoc "Shared process observations, contracts and bounded native frame transactions."
  use Boundary,
    type: :strict,
    deps: [],
    exports: [
      Exchange,
      Deadline,
      Contract.Status,
      Contract.Capabilities,
      Wire,
      Wire.Frame,
      Wire.Codec,
      Observation,
      Monitors,
      Delivery,
      Parameters,
      Calls,
      Contract.Error,
      Contract.Event,
      Contract.Channel,
      Contract.Result,
      Contract.Cursor,
      Contract.ReadResult,
      Contract.WriteReceipt,
      Contract.WriteStatus
    ]
end
