defmodule SubInd.Contract.Handle do
  @moduledoc "Opaque, serializable identity of one native session incarnation. Not a bearer secret."
  @enforce_keys [:namespace, :id, :incarnation]
  defstruct [:namespace, :id, :incarnation, host: "local", mode: :local_independent]
  def key(h), do: {h.host, h.mode, h.namespace, h.incarnation, h.id}

  @type t :: %__MODULE__{
          host: binary(),
          mode: :local_independent | :remote_independent,
          namespace: <<_::128>>,
          id: <<_::128>>,
          incarnation: <<_::128>>
        }
end
