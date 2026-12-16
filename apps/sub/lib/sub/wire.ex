defmodule Sub.Wire do
  @moduledoc false
  use Boundary, type: :strict, deps: [Sub.Contract], exports: []
  defdelegate encode(kind, request, epoch, payload), to: Sub.Wire.Frame
  defdelegate decode(frame), to: Sub.Wire.Frame
  defdelegate channel(channel), to: Sub.Wire.Frame
end
