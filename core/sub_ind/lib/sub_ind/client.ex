defmodule SubInd.Client do
  @moduledoc """
  Immutable execution host and trusted route. Construction performs no I/O.

  Credentials are excluded from inspection and recovery anchors.
  """
  @enforce_keys [:host, :route, :provider]
  @derive {Inspect, only: [:host]}
  defstruct @enforce_keys

  @type t :: %__MODULE__{host: binary(), route: :local | map(), provider: module() | nil}
  def host?(s), do: text?(s) and byte_size(s) <= 256

  defp text?(s),
    do: is_binary(s) and byte_size(s) > 0 and String.valid?(s) and not String.contains?(s, <<0>>)


end
