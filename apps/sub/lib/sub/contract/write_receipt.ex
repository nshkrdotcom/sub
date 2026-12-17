defmodule Sub.Contract.WriteReceipt do
  @moduledoc "Native acceptance of bounded stdin bytes, not application consumption."
  defstruct [:op_id, :input_offset, :accepted_bytes, :written_bytes, :state]
  @type t :: %__MODULE__{}
  def from_wire(m),
    do: %__MODULE__{
      op_id: Base.decode16!(m["op_id"], case: :lower),
      input_offset: Sub.Contract.Cursor.parse(m["input_offset"]),
      accepted_bytes: m["accepted_bytes"],
      written_bytes: m["written_bytes"],
      state:
        Enum.find([:accepted, :written, :partial], :unknown, &(Atom.to_string(&1) == m["state"]))
    }
end
