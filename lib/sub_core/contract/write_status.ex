defmodule SubCore.Contract.WriteStatus do
  @moduledoc "Observed kernel-pipe write progress or terminal failure."
  defstruct [:op_id, :input_offset, :accepted_bytes, :written_bytes, :state]
  @type t :: %__MODULE__{}
end
