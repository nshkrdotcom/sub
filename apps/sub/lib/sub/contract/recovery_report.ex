defmodule Sub.Contract.RecoveryReport do
  @moduledoc "A bounded native discovery report for one recoverable namespace."
  defstruct [:namespace, entries: []]
  @type t :: %__MODULE__{}
end
