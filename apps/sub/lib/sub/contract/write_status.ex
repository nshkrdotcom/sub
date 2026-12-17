defmodule Sub.Contract.WriteStatus do
  @moduledoc "Observed kernel-pipe write progress or terminal failure."
  defstruct [:op_id, :input_offset, :accepted_bytes, :written_bytes, :state]
  @type t :: %__MODULE__{}
  def from_wire(m),
    do: struct(__MODULE__, Map.from_struct(Sub.Contract.WriteReceipt.from_wire(m)))
end
