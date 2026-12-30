defmodule SubCore.Contract.Event do
  @moduledoc "Bounded lifecycle notification; acknowledge its sequence to receive the next update."
  defstruct [:tag, :snapshot, :detail]
  @type t :: %__MODULE__{}
end
