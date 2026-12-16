defmodule Sub.Contract.Stats do
  @moduledoc "Native accounting sample; missing fields are not reported as zero."
  defstruct [:source, :freshness, :fields]
  @type t :: %__MODULE__{}
end
