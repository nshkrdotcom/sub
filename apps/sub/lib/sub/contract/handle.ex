defmodule Sub.Contract.Handle do
  @moduledoc "Opaque, serializable identity of one native session incarnation. Not a bearer secret."
  @enforce_keys [:namespace, :id, :incarnation]
  defstruct [:namespace, :id, :incarnation, host: "local", mode: :local_direct]
  def key(h), do: {h.host, h.mode, h.namespace, h.id, h.incarnation}

  @type t :: %__MODULE__{
          namespace: <<_::128>>,
          id: <<_::128>>,
          incarnation: <<_::128>> | nil,
          host: binary(),
          mode: :local_direct | :remote_direct
        }
end
