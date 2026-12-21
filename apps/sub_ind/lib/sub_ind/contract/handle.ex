defmodule SubInd.Contract.Handle do
  @moduledoc "Opaque, serializable identity of one native session incarnation. Not a bearer secret."
  @enforce_keys [:namespace, :id, :incarnation]
  defstruct [:namespace, :id, :incarnation]
  @type t :: %__MODULE__{namespace: binary(), id: <<_::128>>, incarnation: <<_::128>> | nil}
end
