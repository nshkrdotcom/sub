defmodule SubCore.Contract.ReadResult do
  @moduledoc "A demand-read result. Gaps and EOF are explicit and do not acknowledge data."
  defstruct [:channel, :cursor, :next_cursor, data: <<>>, eof?: false, gap: nil]
  @type t :: %__MODULE__{}
end
